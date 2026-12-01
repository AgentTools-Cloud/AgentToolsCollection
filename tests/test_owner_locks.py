from contextlib import closing

from directory import db


def test_shared_host_human_verdict_survives_refresh(tmp_path):
    database = tmp_path / "directory.db"
    db.init_db(str(database))
    host = "reviewed-shared.example.test"
    with db.writer(str(database)) as conn:
        conn.execute(
            "INSERT INTO shared_hosts(host,path_count,listing_count,verdict,updated_at) "
            "VALUES(?,2,2,'shared',1)", (host,))
        db.refresh_shared_hosts(conn, min_paths=20)
    with closing(db.connect(str(database), read_only=True)) as conn:
        assert db.is_shared_host(conn, host)


def test_owner_locked_submission_cannot_overwrite_listing(
        tmp_path, monkeypatch):
    from directory import jobs

    database = tmp_path / "directory.db"
    db.init_db(str(database))
    with db.writer(str(database)) as conn:
        _, listing_id = db.upsert_service(conn, {
            "slug": "owned-service", "name": "Owner name",
            "url": "https://owned.example.test/api",
            "description": "Owner description", "source": "test",
            "source_id": "owned",})
        conn.execute("UPDATE services SET owner_verified=1 WHERE id=?",
                     (listing_id,))
        submission_id = db.create_submission(conn, {
            "name": "Attacker name", "description": "Attacker description",
            "url": "https://owned.example.test/api",
        })
    real_connect = db.connect
    monkeypatch.setattr(
        db, "connect",
        lambda db_path=db.DEFAULT_DB_PATH, read_only=False, set_wal=True:
            real_connect(str(database), read_only=read_only, set_wal=set_wal))
    monkeypatch.setattr(jobs.crawlers, "fetch_wellknown_resources",
                        lambda *args, **kwargs: {})
    outcome = jobs._approve(submission_id)
    assert outcome["owner_locked"] is True
    with closing(real_connect(str(database), read_only=True)) as conn:
        row = conn.execute(
            "SELECT name,description FROM services WHERE id=?", (listing_id,)
        ).fetchone()
        assert row["name"] == "Owner name"
        assert row["description"] == "Owner description"
        assert conn.execute(
            "SELECT status FROM submissions WHERE id=?", (submission_id,)
        ).fetchone()[0] == "owner_locked"


def test_owner_lock_ignores_slug_and_matches_exact_endpoint(tmp_path):
    database = tmp_path / "directory.db"
    db.init_db(str(database))
    with db.writer(str(database)) as conn:
        _, mcp_id = db.upsert_mcp_server(conn, {
            "slug": "owned-mcp", "name": "Owner MCP",
            "endpoint_url": "https://owner.example.test/mcp",
            "source": "test", "source_id": "owned-mcp"})
        conn.execute("UPDATE mcp_servers SET owner_verified=1 WHERE id=?",
                     (mcp_id,))
        assert (db.find_owner_locked_listing(
            conn, "mcp", "https://attacker.example.test/mcp", "owned-mcp")
            is None)
        locked = db.find_owner_locked_listing(
            conn, "mcp", "https://owner.example.test/mcp", "other-slug")
        assert locked["id"] == mcp_id


def test_pending_claim_cannot_verify_after_host_becomes_shared(
        tmp_path, monkeypatch):
    from directory import ownership

    database = tmp_path / "directory.db"
    db.init_db(str(database))
    host = "becomes-shared.example.test"
    with db.writer(str(database)) as conn:
        user_id = db.upsert_user(conn, "github", "pending-shared", login="owner")
        claim_id, token = ownership.issue(
            conn, user_id, host, "wellknown_file")
        conn.execute(
            "INSERT INTO shared_hosts(host,path_count,listing_count,verdict,updated_at) "
            "VALUES(?,20,20,'shared',1)", (host,))
    monkeypatch.setattr(ownership, "probe", lambda *args: (True, "ok"))
    with db.writer(str(database)) as conn:
        ok, detail = ownership.verify_claim(conn, claim_id, token)
        assert ok is False
        assert "shared" in detail
        assert conn.execute(
            "SELECT status FROM domain_ownership WHERE id=?", (claim_id,)
        ).fetchone()[0] == "pending"
