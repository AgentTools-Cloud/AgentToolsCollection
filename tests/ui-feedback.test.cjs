const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

function template(name) {
  return readFileSync(path.join(__dirname, '../directory/templates', name), 'utf8');
}

test('wallet confirmation uses the signed six-decimal amount before signing', async () => {
  const script = [...template('service.html').matchAll(/<script>([\s\S]*?)<\/script>/g)]
    .map(match => match[1]).find(source => source.includes("getElementById('pv-start')"));
  const USDC = '0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913';
  for (const [atomic, expected, signedValue = atomic, recipient = 'recipient'] of [
    ['1','0.000001'], ['49','0.000049'], ['100','0.0001'], ['1000000','1'],
    ['000049','0.000049'], ['000049','0.000049','49'], ['49','0.000049','000049'],
    ['000000',null], ['000049',null,'000048'], ['0001000001',null], ['49.0',null], ['49\n',null],
    ['100',null,'1'], ['100',null,'100','different'], ['1000001',null],
  ]) {
    let click, prompt;
    const output = {}, methods = [], requests = [];
    const button = {dataset: {slug:'fixture'}, addEventListener: (_, callback) => { click = callback; }};
    vm.runInNewContext(script, {
      document: {getElementById: id => id === 'pv-start' ? button : output},
      window: {ethereum: {request: async ({method}) => { methods.push(method); return ['payer']; }}},
      confirm: message => { prompt = message; return false; },
      fetch: async url => { requests.push(url); return {ok: true, json: async () => ({
        amount_atomic: atomic, pay_to: 'recipient',
        typed_data: {domain: {chainId: 8453, verifyingContract: USDC}, message: {value: signedValue, to: recipient}},
      })}; },
    });
    await click();
    if (expected) {
      assert.equal(prompt, `Pay ${expected} USDC on Base to recipient for one call to this endpoint?`);
      assert.match(output.textContent, /Cancelled/);
    } else {
      assert.equal(prompt, undefined);
      assert.match(output.textContent, /Nothing was signed/);
    }
    assert.deepEqual(methods, ['eth_requestAccounts']);
    assert.deepEqual(requests, ['/api/v1/services/fixture/paid-verifications']);
    assert.equal(button.disabled, false);
  }
});

test('a metered price is approved for Permit2 first, then signed as a maximum', async () => {
  const script = [...template('service.html').matchAll(/<script>([\s\S]*?)<\/script>/g)]
    .map(match => match[1]).find(source => source.includes("getElementById('pv-start')"));
  const USDC = '0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913';
  const PERMIT2 = '0x000000000022D473030F116dDEE9F6B43aC78BA3';
  const approvalData = '0x095ea7b3' + PERMIT2.slice(2).toLowerCase().padStart(64, '0') + (2500).toString(16).padStart(64, '0');
  const quote = {id: 'v1', scheme: 'upto', amount_atomic: '2500', pay_to: '0xSeller', typed_data: {
    domain: {chainId: 8453, verifyingContract: PERMIT2},
    message: {permitted: {token: USDC, amount: '2500'}, spender: '0x4020A4f3b7b90ccA423B9fabCc0CE57C6C240002',
              witness: {to: '0xSeller'}},
  }};
  for (const [data, overrides, expected] of [
    [approvalData, {}, /Charged 0\.0011 USDC of at most 0\.0025/],
    [approvalData.slice(0, -1) + 'f', {}, /approval does not match/],
    [approvalData, {spender: '0xElsewhere'}, /Nothing was signed/],
    [approvalData, {deadline: String(Math.floor(Date.now() / 1000) + 7200)}, /Nothing was signed/],
  ]) {
    let click, approved = false;
    const output = {}, sent = [], prompts = [];
    const button = {dataset: {slug:'fixture'}, addEventListener: (_, callback) => { click = callback; }};
    vm.runInNewContext(script, {
      document: {getElementById: id => id === 'pv-start' ? button : output},
      setTimeout: callback => callback(),
      window: {ethereum: {request: async ({method, params}) => {
        sent.push(method);
        if (method === 'eth_sendTransaction') { assert.equal(params[0].to, USDC); approved = true; return '0xhash'; }
        if (method === 'eth_getTransactionReceipt') return {status: '0x1'};
        return method === 'eth_requestAccounts' ? ['payer'] : '0xsig';
      }}},
      confirm: message => { prompts.push(message); return true; },
      fetch: async url => ({ok: true, json: async () => {
        if (url.endsWith('/execute')) return {status: 'succeeded', charged_usd: 0.0011};
        if (!approved) return {approval_required: true, amount_atomic: '2500', approval: {to: USDC, data}};
        const typed = structuredClone(quote.typed_data);
        Object.assign(typed.message, overrides);
        return {...quote, typed_data: typed};
      }}),
    });
    await click();
    assert.match(output.textContent, expected);
    assert.equal(sent.includes('eth_signTypedData_v4'), expected.source.startsWith('Charged'));
    if (data !== approvalData) assert.equal(sent.includes('eth_sendTransaction'), false);
  }
});

test('server validation identifies the offending field and preserves readable HTTP errors', () => {
  const script = template('submit.html').split('function submissionError(')[1].split('async function _post(')[0];
  const hint = {}, attrs = {}, field = {id:'a2a-contact', labels:[{textContent:'Contact email'}],
    hasAttribute: key => key in attrs, setAttribute: (key,value) => { attrs[key]=value; },
    after: element => assert.equal(element,hint), focus() { this.focused=true; }};
  const form = {elements:{namedItem: name => name === 'contact' ? field : null}};
  const error = vm.runInNewContext(`(function submissionError(${script})`, {document:{createElement: () => hint}});
  assert.equal(error(form,{detail:[{loc:['body','contact'],msg:'Invalid email address.'}]},422), 'Contact email: Invalid email address.');
  assert.equal(attrs['aria-describedby'], hint.id);
  assert.equal(attrs['aria-invalid'], 'true');
  assert.equal(field.focused, true);
  assert.equal(error(form,{detail:{message:'Use a stable URL.'}},422),'Use a stable URL.');
  assert.equal(error(form,null,503),'Unable to submit (HTTP 503).');
});

test('submissions distinguish review, listing, rejection and transport outcomes without duplicate requests', async () => {
  const source = template('submit.html');
  const handlers = source.slice(source.indexOf('function submissionError('), source.indexOf('function submitX402('));
  for (const [payload, message, resets, hasLink] of [
    [{status:'queued_for_review'}, /queued for review/, 0, false],
    [{status:'already_pending'}, /already awaiting review/, 0, false],
    [{status:'rejected',message:'Cannot verify this URL.'}, /Cannot verify this URL/, 0, false],
    [{status:'already_listed',slug:'example'}, /Already in the directory/, 0, true],
    [{status:'updated',slug:'example'}, /listing was updated/, 0, true],
    [{status:'listed',slug:'example'}, /listing is live/, 1, true],
    [null, /Check your connection/, 0, false],
  ]) {
    let release, requests = 0, resetCount = 0;
    const button = {disabled:false}, output = {append(space, link) { this.link = link; }};
    const form = {id:'form-mcp', querySelector: selector => selector === '.submit-result' ? output : button,
      querySelectorAll: () => [], reset: () => { resetCount++; }};
    const post = vm.runInNewContext(`${handlers}\n_post`, {document:{createElement: () => ({})}, fetch: async () => {
      requests++;
      await new Promise(resolve => { release = resolve; });
      if (!payload) throw new Error('offline');
      return {ok:true, json:async () => payload};
    }});
    const pending = post('/fixture', {}, form);
    assert.equal(button.disabled, true);
    await post('/fixture', {}, form);
    release();
    await pending;
    assert.equal(requests, 1);
    assert.match(output.textContent, message);
    assert.equal(output.link?.href, hasLink ? '/mcp/servers/example' : undefined);
    assert.equal(resetCount, resets);
    assert.equal(button.disabled, false);
  }
});