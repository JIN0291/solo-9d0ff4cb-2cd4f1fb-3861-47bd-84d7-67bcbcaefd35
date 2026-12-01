import httpx
import pytest
from fastapi.testclient import TestClient

from app.main import create_app


@pytest.fixture()
def client(tmp_path):
    app = create_app(db_path=str(tmp_path / "replica.db"), retention_limit=2)
    with TestClient(app) as c:
        yield c


def ingest(c, *ops, term=0):
    r = c.post("/ingest", json={"term": term, "ops": list(ops)})
    assert r.status_code == 200, r.text
    return r.json()


def insert(reading_id, point, value):
    return {"op": "insert", "id": reading_id, "point": point, "value": value}


def delete(reading_id):
    return {"op": "delete", "id": reading_id}


def test_replay_in_commit_order_and_point_view(client):
    ingest(
        client,
        insert(1, "P1", 10.0),
        insert(2, "P1", 11.0),
        insert(3, "P1", 12.0),
    )
    # float values are stored as REAL; compare as numbers
    assert client.get("/points/P1/readings").json()["items"] == []

    r = client.post("/replay", json={})
    assert r.status_code == 200
    assert r.json() == {"applied": 3, "applied_seq": 3, "revoked_exports": []}

    view = client.get("/points/P1/readings").json()
    assert [i["id"] for i in view["items"]] == [1, 2, 3]
    assert view["as_of_seq"] == 3

    ingest(client, delete(2), insert(4, "P1", 13.0))
    client.post("/replay", json={})
    view = client.get("/points/P1/readings").json()
    assert [i["id"] for i in view["items"]] == [1, 3, 4]


def test_point_readings_keyset_pagination(client):
    ingest(client, *[insert(i, "P1", float(i)) for i in range(1, 8)])
    client.post("/replay", json={})
    first = client.get("/points/P1/readings", params={"limit": 3}).json()
    assert [i["id"] for i in first["items"]] == [1, 2, 3]
    assert first["next_after"] == 3 and first["has_more"] is True
    second = client.get(
        "/points/P1/readings", params={"limit": 3, "after": first["next_after"]}
    ).json()
    assert [i["id"] for i in second["items"]] == [4, 5, 6]
    third = client.get(
        "/points/P1/readings", params={"limit": 3, "after": second["next_after"]}
    ).json()
    assert [i["id"] for i in third["items"]] == [7]
    assert third["has_more"] is False and third["next_after"] is None


def test_export_snapshot_does_not_copy_and_pages_original(client):
    ingest(client, *[insert(i, "P1", float(i)) for i in range(1, 6)])
    client.post("/replay", json={})
    opened = client.post("/exports", json={"point": "P1"}).json()
    assert opened["pinned_readings"] == 5

    # reopen a new replica-side view; the export keeps paging its own snapshot
    ingest(client, insert(6, "P1", 6.0), delete(2))
    client.post("/replay", json={})

    point_ids = [i["id"] for i in client.get("/points/P1/readings").json()["items"]]
    assert point_ids == [1, 3, 4, 5, 6]

    page = client.get(f"/exports/{opened['export_id']}/readings", params={"limit": 2}).json()
    assert [i["id"] for i in page["items"]] == [1, 2]
    assert page["items"][1]["presently_deleted"] is True
    page2 = client.get(
        f"/exports/{opened['export_id']}/readings",
        params={"limit": 10, "after": page["next_after"]},
    ).json()
    # the reading deleted after the export opened is still returned from the snapshot
    assert [i["id"] for i in page2["items"]] == [3, 4, 5]


def test_replay_does_not_wait_for_export(client):
    ingest(client, insert(1, "P1", 1.0), insert(2, "P1", 2.0))
    client.post("/replay", json={})
    export = client.post("/exports", json={"point": "P1"}).json()
    ingest(client, delete(1), insert(3, "P1", 3.0))
    # replay succeeds while the export is still "in flight" (never closed)
    assert client.post("/replay", json={}).status_code == 200
    page = client.get(f"/exports/{export['export_id']}/readings").json()
    assert [i["id"] for i in page["items"]] == [1, 2]


def test_shared_deleted_reading_counts_once(client):
    ingest(client, insert(1, "P1", 1.0), insert(2, "P1", 2.0), insert(3, "P1", 3.0))
    client.post("/replay", json={})
    e1 = client.post("/exports", json={"point": "P1"}).json()
    e2 = client.post("/exports", json={"point": "P1"}).json()

    # two deleted readings, both shared by two exports -> 2 slots, not 4
    ingest(client, delete(2), delete(3))
    replay = client.post("/replay", json={}).json()
    assert replay["revoked_exports"] == []
    state = client.get("/state").json()
    assert state["retained_deleted_count"] == 2
    assert all(set(d["pinned_by"]) == {e1["export_id"], e2["export_id"]}
               for d in state["retained_deleted_readings"])

    # a third distinct deleted reading shared by both exceeds limit=2; freeing
    # it requires dropping both exports, and each revocation frees its pins
    ingest(client, delete(1))
    replay = client.post("/replay", json={}).json()
    assert [r["export_id"] for r in replay["revoked_exports"]] == [
        e1["export_id"],
        e2["export_id"],
    ]
    assert client.get(f"/exports/{e1['export_id']}").json()["status"] == "revoked"
    assert client.get(f"/exports/{e2['export_id']}").json()["status"] == "revoked"
    assert client.get("/state").json()["retained_deleted_count"] == 0
    for e in (e1, e2):
        r = client.get(f"/exports/{e['export_id']}/readings")
        assert r.status_code == 410
        assert r.json()["detail"]["error"] == "export_revoked"


def test_retention_evicts_earliest_first_until_under_limit(client):
    # limit=2. e1 is opened while 1..5 are visible; e2 only sees 6 onwards active.
    ingest(client, *[insert(i, "P1", float(i)) for i in range(1, 6)])
    client.post("/replay", json={})
    e1 = client.post("/exports", json={"point": "P1"}).json()
    ingest(client, delete(2))
    client.post("/replay", json={})
    ingest(client, insert(6, "P1", 6.0))
    client.post("/replay", json={})
    e2 = client.post("/exports", json={"point": "P1"}).json()

    ingest(client, delete(3), delete(4))
    replay = client.post("/replay", json={}).json()
    # evicting e1 frees its exclusive pin on 2; 3 and 4 stay pinned by e2 -> 2
    assert [r["export_id"] for r in replay["revoked_exports"]] == [e1["export_id"]]
    state = client.get("/state").json()
    assert state["retained_deleted_count"] == 2
    assert {d["id"] for d in state["retained_deleted_readings"]} == {3, 4}
    assert client.get(f"/exports/{e1['export_id']}/readings").status_code == 410
    e2_page = client.get(f"/exports/{e2['export_id']}/readings")
    assert e2_page.status_code == 200
    assert [i["id"] for i in e2_page.json()["items"]] == [1, 3, 4, 5, 6]
    assert [i["presently_deleted"] for i in e2_page.json()["items"]] == [
        False,
        True,
        True,
        False,
        False,
    ]


def test_failed_replay_leaves_readings_and_exports_intact(client):
    ingest(client, *[insert(i, "P1", float(i)) for i in range(1, 4)])
    client.post("/replay", json={})
    export = client.post("/exports", json={"point": "P1"}).json()
    before_state = client.get("/state").json()
    before_page = client.get(f"/exports/{export['export_id']}/readings").json()
    before_points = client.get("/points/P1/readings").json()

    ingest(client, delete(2), delete(3))
    applied_seq = before_state["applied_seq"]
    r = client.post("/replay", json={"fail_at_seq": applied_seq + 2})
    assert r.status_code == 409
    detail = r.json()["detail"]
    assert detail["error"] == "replay_failed" and detail["seq"] == applied_seq + 2

    after_state = client.get("/state").json()
    assert after_state["applied_seq"] == applied_seq
    assert after_state["exports"] == before_state["exports"]
    assert after_state["retained_deleted_readings"] == before_state["retained_deleted_readings"]
    assert client.get("/points/P1/readings").json() == before_points
    assert client.get(f"/exports/{export['export_id']}/readings").json() == before_page
    # ops remain pending and can be replayed later
    assert after_state["pending_ops"] == 2
    assert client.post("/replay", json={}).json()["applied"] == 2


def test_replay_limit_partial_batches(client):
    ingest(client, *[insert(i, "P1", float(i)) for i in range(1, 6)])
    first = client.post("/replay", json={"limit": 2}).json()
    assert first["applied"] == 2 and first["applied_seq"] == 2
    assert client.get("/state").json()["pending_ops"] == 3
    second = client.post("/replay", json={}).json()
    assert second["applied"] == 3 and second["applied_seq"] == 5


def test_validation_errors(client):
    assert client.post("/ingest", json={"ops": []}).status_code == 422
    assert (
        client.post("/ingest", json={"ops": [{"op": "nope", "id": 1}]}).status_code == 422
    )
    assert client.post("/ingest", json={"ops": [insert(1, "P1", 1.0)]}).status_code == 200
    assert client.get("/exports/exp_missing").status_code == 404
    assert client.get("/exports/exp_missing/readings").status_code == 404


def test_export_only_sees_applied_state(client):
    ingest(client, insert(1, "P1", 1.0))
    client.post("/replay", json={})
    ingest(client, insert(2, "P1", 2.0))  # committed but not yet replayed
    export = client.post("/exports", json={"point": "P1"}).json()
    assert export["as_of_seq"] == 1
    assert export["pinned_readings"] == 1
    page = client.get(f"/exports/{export['export_id']}/readings").json()
    assert [i["id"] for i in page["items"]] == [1]
    # once replayed it shows up in the point view, but this export's snapshot is unchanged
    client.post("/replay", json={})
    page = client.get(f"/exports/{export['export_id']}/readings").json()
    assert [i["id"] for i in page["items"]] == [1]
    assert [i["id"] for i in client.get("/points/P1/readings").json()["items"]] == [1, 2]


def test_httpx_client_smoke():
    # ensure the pinned httpx/starlette test stack is importable for the harness
    assert httpx.__version__


# ------------------------------------------------------- leadership switching


def prepare(c, term, common_seq, *new_ops):
    r = c.post(
        "/leadership/prepare",
        json={"term": term, "common_seq": common_seq, "new_ops": list(new_ops)},
    )
    assert r.status_code == 200, r.text
    return r.json()


def commit(c, term, expect=200):
    r = c.post("/leadership/commit", json={"term": term})
    assert r.status_code == expect, r.text
    return r.json()


def test_state_starts_at_term_zero(client):
    state = client.get("/state").json()
    assert state["term"] == 0
    assert state["pending_switch"] is None


def test_successful_switch_keeps_prefix_replaces_tail_and_bumps_term(client):
    # old primary: seqs 1..3 are the shared history (all replayed); seqs 4..5
    # diverge and stay pending, so the watermark never passes the common seq.
    ingest(client, insert(1, "P1", 1.0), insert(2, "P1", 1.5), insert(3, "P1", 2.0))
    client.post("/replay", json={})
    client.post("/exports", json={"point": "P1"})  # export must survive the switch
    ingest(client, insert(4, "P1", 99.0))
    assert client.get("/state").json()["applied_seq"] == 3

    # preparation: shared prefix ends at seq 3; the new primary's tail replaces seq 4+
    prepared = prepare(client, 0, 3, insert(30, "P1", 3.0), delete(1))
    assert prepared == {
        "staged": True,
        "term": 0,
        "common_seq": 3,
        "new_ops": 2,
        "staged_at": prepared["staged_at"],
    }
    # preparing does not change the live log, watermark, readings or term
    state = client.get("/state").json()
    assert state["term"] == 0 and state["applied_seq"] == 3 and state["pending_ops"] == 1
    assert state["pending_switch"] == {
        "term": 0,
        "common_seq": 3,
        "new_ops": 2,
        "staged_at": state["pending_switch"]["staged_at"],
    }
    assert [i["id"] for i in client.get("/points/P1/readings").json()["items"]] == [1, 2, 3]

    # old-primary commits keep flowing in while the switch is being prepared;
    # they sit pending because applying them would cross the common seq.
    ingest(client, insert(5, "P1", 5.0))
    assert client.get("/state").json()["pending_ops"] == 2
    assert client.get("/state").json()["applied_seq"] == 3

    result = commit(client, 0)
    assert result["switched"] is True
    assert result["previous_term"] == 0 and result["term"] == 1
    assert result["common_seq"] == 3
    assert result["replaced_ops"] == 2          # old seqs 4 and 5 are discarded
    assert result["new_ops"] == 2
    assert result["new_seqs"] == [4, 5]         # renumbered contiguously after common seq
    assert result["next_seq"] == 6

    state = client.get("/state").json()
    assert state["term"] == 1
    assert state["pending_switch"] is None
    assert state["applied_seq"] == 3            # readings unchanged: watermark still inside prefix
    assert state["pending_ops"] == 2
    # visible readings are exactly what seqs 1..3 produced
    assert [i["id"] for i in client.get("/points/P1/readings").json()["items"]] == [1, 2, 3]

    # later writes continue numbering after the new tail
    accepted = ingest(client, insert(6, "P1", 6.0), term=1)
    assert accepted["seqs"] == [6]
    replayed = client.post("/replay", json={}).json()
    assert replayed["applied_seq"] == 6
    # new tail applied: insert 30, delete 1, insert 6; point view is sorted by reading id
    assert [i["id"] for i in client.get("/points/P1/readings").json()["items"]] == [2, 3, 6, 30]


def test_switch_with_empty_tail_resets_autoincrement_and_keeps_continuous_seqs(client):
    ingest(client, insert(1, "P1", 1.0), insert(2, "P1", 2.0), insert(3, "P1", 3.0))
    prepare(client, 0, 1)  # no new primary entries yet; old seqs 2..3 are discarded
    result = commit(client, 0)
    assert result["new_ops"] == 0 and result["new_seqs"] == []
    assert result["next_seq"] == 2
    # the next ingest must take seq 2, not jump after the old max seq 3
    assert ingest(client, insert(7, "P1", 7.0), term=1)["seqs"] == [2]
    client.post("/replay", json={})
    assert [i["id"] for i in client.get("/points/P1/readings").json()["items"]] == [1, 7]


def test_switch_with_common_seq_zero_on_fresh_replica(client):
    prepare(client, 0, 0, insert(1, "P1", 1.0))
    result = commit(client, 0)
    assert result["common_seq"] == 0 and result["replaced_ops"] == 0
    assert result["new_seqs"] == [1] and result["next_seq"] == 2
    assert client.get("/state").json()["term"] == 1


def test_ingest_rejects_stale_term_and_remembers_after_restart(client, tmp_path):
    db_path = str(tmp_path / "replica.db")
    ingest(client, insert(1, "P1", 1.0))  # term omitted -> treated as 0, the initial term
    client.post("/replay", json={})  # watermark = 1, so common_seq 1 remains valid
    prepare(client, 0, 1, insert(2, "P1", 2.0))
    commit(client, 0)
    assert client.get("/state").json()["term"] == 1

    # late old-term commit is rejected with 409 and leaves the log untouched
    r = client.post("/ingest", json={"term": 0, "ops": [insert(9, "P1", 9.0)]})
    assert r.status_code == 409
    detail = r.json()["detail"]
    assert detail["error"] == "stale_term"
    assert detail["submitted_term"] == 0 and detail["current_term"] == 1
    # only the new-primary tail is pending; the rejected late commit added nothing
    assert client.get("/state").json()["pending_ops"] == 1

    # explicit term 0 is stale too; omitting the field is equivalent (default 0)
    r = client.post("/ingest", json={"ops": [insert(9, "P1", 9.0)]})
    assert r.status_code == 409 and r.json()["detail"]["error"] == "stale_term"

    # /ingest only accepts the current term: a higher term is rejected as well
    r = client.post("/ingest", json={"term": 5, "ops": [insert(9, "P1", 9.0)]})
    assert r.status_code == 409 and r.json()["detail"]["error"] == "stale_term"

    # current term is accepted; the staged tail already took seq 2, so this is seq 3
    assert ingest(client, insert(3, "P1", 3.0), term=1)["seqs"] == [3]

    # the term survives a restart: a brand new Store on the same DB file keeps refusing term 0
    client.app.state.store.close()
    restarted = create_app(db_path=db_path, retention_limit=2)
    with TestClient(restarted) as c2:
        assert c2.get("/state").json()["term"] == 1
        r = c2.post("/ingest", json={"term": 0, "ops": [insert(10, "P1", 10.0)]})
        assert r.status_code == 409 and r.json()["detail"]["error"] == "stale_term"
        assert ingest(c2, insert(10, "P1", 10.0), term=1)["seqs"] == [4]


def test_switch_conflict_watermark_past_common_rolls_back_everything(client):
    ingest(
        client,
        insert(1, "P1", 1.0),
        insert(2, "P1", 2.0),
        insert(3, "P1", 3.0),
        delete(2),
    )
    client.post("/replay", json={})  # watermark = 4
    export = client.post("/exports", json={"point": "P1"}).json()

    prepare(client, 0, 2, insert(20, "P1", 20.0))
    before = client.get("/state").json()  # state at the moment of the commit attempt
    before_view = client.get("/points/P1/readings").json()
    r = client.post("/leadership/commit", json={"term": 0})
    assert r.status_code == 409
    detail = r.json()["detail"]
    assert detail["error"] == "watermark_past_common"

    after = client.get("/state").json()
    assert after == before  # log, readings, watermark, term and staged proposal all untouched
    assert client.get("/points/P1/readings").json() == before_view
    assert client.get(f"/exports/{export['export_id']}/readings").status_code == 200

    # replaying further still cannot make it valid; a fresh, correct proposal works
    prepare(client, 0, 4, insert(5, "P1", 5.0))
    commit(client, 0)
    assert client.get("/state").json()["term"] == 1


def test_switch_conflict_common_seq_not_found(client):
    ingest(client, insert(1, "P1", 1.0), insert(2, "P1", 2.0))
    prepare(client, 0, 5)  # log only has seqs 1..2
    before = client.get("/state").json()  # staged proposal included: this is the pre-attempt state
    r = client.post("/leadership/commit", json={"term": 0})
    assert r.status_code == 409 and r.json()["detail"]["error"] == "common_seq_not_found"
    assert client.get("/state").json() == before
    # the staged proposal is still there and can be replaced by a valid one
    prepare(client, 0, 2)
    commit(client, 0)
    assert client.get("/state").json()["term"] == 1


def test_switch_conflict_term_changed(client):
    ingest(client, insert(1, "P1", 1.0))
    prepare(client, 0, 1, insert(2, "P1", 2.0))

    # echoing a term that was never staged is a term_changed conflict
    r = client.post("/leadership/commit", json={"term": 4})
    assert r.status_code == 409 and r.json()["detail"]["error"] == "term_changed"

    # a newer preparation overwrites the old one; committing with the old term now conflicts
    prepare(client, 0, 1, insert(3, "P1", 3.0))
    r = client.post("/leadership/commit", json={"term": 4})
    assert r.status_code == 409 and r.json()["detail"]["error"] == "term_changed"
    assert client.get("/state").json()["term"] == 0  # failed attempts never bump the term

    commit(client, 0)
    # once committed, nothing remains staged; any commit is a term_changed conflict
    r = client.post("/leadership/commit", json={"term": 0})
    assert r.status_code == 409 and r.json()["detail"]["error"] == "term_changed"


def test_prepare_and_ingest_validation(client):
    # malformed preparation payloads are 422 and never stage anything
    r = client.post(
        "/leadership/prepare",
        json={"term": -1, "common_seq": 0, "new_ops": []},
    )
    assert r.status_code == 422
    r = client.post(
        "/leadership/prepare",
        json={"term": 0, "common_seq": 1, "new_ops": [{"op": "nope", "id": 1}]},
    )
    assert r.status_code == 422
    assert client.get("/state").json()["pending_switch"] is None
    # negative term on /ingest is a schema error; stale term is a 409 conflict
    assert client.post("/ingest", json={"term": -1, "ops": [insert(1, "P1", 1.0)]}).status_code == 422

