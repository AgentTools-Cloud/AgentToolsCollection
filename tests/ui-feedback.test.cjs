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
        amount_atomic: atomic, pay_to: 'recipient', typed_data: {message: {value: signedValue, to: recipient}},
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