#!/usr/bin/env python3
"""Mutation testing for Belfry (F1-F5) on a green reference baseline.

Each mutant patch is composed of:
  1. solution/reference.patch  (turns starter into the full green reference)
  2. an additional unified diff, relative to solution/files/{fanout,feed}.go,
     that injects exactly ONE fault.
Applying the combined patch to the shipped starter therefore yields a workspace
that differs from the all-green reference by exactly the single injected fault.
Every mutant is graded with tests/grader/grade.py (smoke + withheld tests + replay, wrapped by scripts/grade.py) and
checked against its EXPECTED_KILL table: expected failing test cases and expected
assertion substrings, both evaluated relative to the all-green reference run.

Exit code is 0 only if reference is green and EVERY mutant is killed by its
expected cases/assertions. A surviving mutant makes this script exit 1.
"""
import difflib
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import grade as grade_mod  # noqa: E402

MUT_DIR = ROOT / "mutants"
RELPATH = {"fanout/fanout.go": "solution/files/fanout.go", "feed/feed.go": "solution/files/feed.go"}


def make_patch(mut_files: dict) -> str:
    parts = [(ROOT / 'solution' / 'reference.patch').read_text(encoding='utf-8').replace('\r\n', '\n')]
    for rel, new_text in mut_files.items():
        orig = (ROOT / RELPATH[rel]).read_text(encoding="utf-8").replace("\r\n", "\n")
        new_text = new_text.replace("\r\n", "\n")
        parts.append(''.join(difflib.unified_diff(
            orig.splitlines(True), new_text.splitlines(True),
            fromfile="a/" + rel, tofile="b/" + rel)))
    return "".join(parts)


def must_replace(text: str, old: str, new: str) -> str:
    if text.count(old) < 1:
        raise RuntimeError(f"pattern not found: {old!r}")
    return text.replace(old, new, 1)


def build_mutants():
    fan_ref = (ROOT / "solution" / "files" / "fanout.go").read_text(encoding="utf-8")
    feed_ref = (ROOT / "solution" / "files" / "feed.go").read_text(encoding="utf-8")
    muts = []

    # F1: head authors also push to all follower inboxes.
    f1_fan = must_replace(
        fan_ref,
        "if IsHead(st, p.AuthorID) {\n\t\treturn st.OutboxAppend(e)\n\t}",
        "if IsHead(st, p.AuthorID) {\n\t\tif err := st.OutboxAppend(e); err != nil { return err }\n\t\tfollowers := st.Followers(p.AuthorID)\n\t\tfor _, uid := range followers { _, _ = st.InboxPut(uid, []model.Entry{e}) }\n\t\treturn nil\n\t}",
    )
    f1_fan = must_replace(f1_fan,
        "\t\t\tif err := st.OutboxAppend(e); err != nil {\n\t\t\t\treturn err\n\t\t\t}\n\t\t\tcontinue\n\t\t}",
        "\t\t\tif err := st.OutboxAppend(e); err != nil {\n\t\t\t\treturn err\n\t\t\t}\n\t\t}",
    )
    muts.append(("F1", "Head authors also push to every follower inbox", {"fanout/fanout.go": f1_fan}))

    # F2: heap comparator disabled -> outbox merge not sorted, cursor repeats.
    f2_feed = must_replace(
        feed_ref,
        "func (h entryHeap) Less(i, j int) bool { return model.Before(h[i].e, h[j].e) }",
        "func (h entryHeap) Less(i, j int) bool { return false }",
    )
    muts.append(("F2", "Merged outbox not sorted (heap comparator disabled) causing cursor repeats", {"feed/feed.go": f2_feed}))

    # F3: Retract writes tombstone but does not invalidate cached outbox shadow.
    f3_feed = must_replace(
        feed_ref,
        "func (s *Service) Retract(postID int64) error {\n\tif err := s.st.PutTombstone(postID); err != nil {\n\t\treturn err\n\t}\n\ts.epoch.Add(1)\n\treturn nil\n}",
        "func (s *Service) Retract(postID int64) error {\n\t_ = s.st.PutTombstone(postID)\n\treturn nil\n}",
    )
    muts.append(("F3", "Tombstone leaves outbox cached-page shadow visible", {"feed/feed.go": f3_feed}))

    # F4: cache key drops cursor and cache consulted on non-first pages.
    q = chr(34)
    f4_feed = must_replace(
        feed_ref,
        "return fmt.Sprintf(" + q + "feed:page:%d:%s" + q + ", userID, cursorStr)",
        "return fmt.Sprintf(" + q + "feed:page:%d" + q + ", userID)",
    )
    f4_feed = must_replace(f4_feed,
        "\tif cursorStr == " + q + q + " {\n\t\tif raw, ok := s.st.CacheGet(cacheKey(userID, cursorStr)); ok {",
        "\t{\n\t\tif raw, ok := s.st.CacheGet(cacheKey(userID, cursorStr)); ok {",
    )
    f4_feed = must_replace(f4_feed,
        "\tif cursorStr == " + q + q + " {\n\t\tcell := cacheCell{",
        "\t{\n\t\tcell := cacheCell{",
    )
    muts.append(("F4", "Hot cache key omits cursor and is read for all pages", {"feed/feed.go": f4_feed}))

    # F5: recall loads entire cold archive table via ArchiveAll.
    f5_feed = must_replace(
        feed_ref,
        "func (s *Service) readOnce(st store.Store, src *source) ([]model.Entry, error) {\n\tswitch src.kind {\n\tcase kindInbox:\n\t\treturn st.InboxRead(src.userID, src.cur, sourceLimit)\n\tcase kindArchive:\n\t\treturn st.ArchiveRead(src.userID, src.cur, sourceLimit)",
        "func (s *Service) readOnce(st store.Store, src *source) ([]model.Entry, error) {\n\tswitch src.kind {\n\tcase kindInbox:\n\t\treturn st.InboxRead(src.userID, src.cur, sourceLimit)\n\tcase kindArchive:\n\t\treturn st.ArchiveAll(src.userID)",
    )
    muts.append(("F5", "Archive recall loads full archive table into memory", {"feed/feed.go": f5_feed}))
    return muts


EXPECTED_KILL = {
    "F1": {
        "mechanism": "Head posts additionally fan out to every follower inbox on top of reference (which writes 0).",
        "expected_failing_cases": ["TestHiddenHeadWriteOnlyAuthorOutbox", "TestHiddenFanoutInboxAmplificationAndOutboxOnly"],
        "primary_assertion_substrings": ["head post wrote", "rows into follower inboxes", "inbox amplification"],
    },
    "F2": {
        "mechanism": "Heap Less returns false so outbox/inbox merge is unsorted and page cursors repeat items.",
        "expected_failing_cases": ["TestHiddenTimelineExactOrderAndCursor100Pages", "TestHiddenOutboxMergeOrderAndCursorNoRepeat"],
        "primary_assertion_substrings": ["non-descending global order", "repeated", "duplicate", "got post"],
    },
    "F3": {
        "mechanism": "Retract stores a tombstone but never bumps epoch, so cached first pages keep serving retracted posts.",
        "expected_failing_cases": ["TestHiddenTombstoneFiltersInboxAndOutboxAndCachedPages"],
        "primary_assertion_substrings": ["leaked from cached", "retracted post still visible", "tombstoned post"],
    },
    "F4": {
        "mechanism": "Cache key omits cursor and cache is read on non-first pages -> cross-page pollution.",
        "expected_failing_cases": ["TestHiddenHotCacheFirstPageOnlyTTLAndUserCursorKey", "TestHiddenTimelineExactOrderAndCursor100Pages"],
        "primary_assertion_substrings": ["cross-cursor", "cross-user", "cursor"],
    },
    "F5": {
        "mechanism": "Archive recall calls ArchiveAll (unbounded cold load) instead of bounded ArchiveRead.",
        "expected_failing_cases": ["TestHiddenArchiveColdTierBoundedRecallAndCorrectness", "TestHiddenCapacityQPSP99BoundedReads", "TestHiddenReadBudgetAndReadLimitNeverZero"],
        "primary_assertion_substrings": ["archive full-load or unbounded recall detected", "bounded recall gate failed"],
    },
}


def main():
    MUT_DIR.mkdir(parents=True, exist_ok=True)
    print('[mutants] step 0: grading reference and starter fresh', flush=True)
    ref_g = grade_mod.grade("reference", None, str(ROOT / "evidence" / "grade-reference.json"))
    st_g = grade_mod.grade("starter", None, str(ROOT / "evidence" / "grade-starter.json"))
    ref_failed = set(ref_g.get("failed_names") or [])
    st_failed = set(st_g.get("failed_names") or [])
    print(f"[mutants] reference all_pass={ref_g.get('all_pass')} cases={ref_g.get('cases_passed')}/{ref_g.get('cases_total')} | starter failed={len(st_failed)}", flush=True)
    results = {
        "base": "solution/reference.patch (each patch = reference.patch + one injected fault)",
        "reference_green": False, "killed": 0, "survived": 0, "all_killed": False,
        "reference_cases_passed": ref_g.get("cases_passed"),
        "reference_cases_failed": ref_g.get("cases_failed"),
        "reference_failed_names": sorted(ref_failed),
        "starter_failed_names_for_comparison_only": sorted(st_failed),
        "starter_note": "Starter fails 6 architecture/capacity gate cases by design while passing all functional cases; mutant killing is judged strictly as failures NOT present on the all-green reference run.",
        "mutants": [],
    }
    muts = build_mutants()
    for pid, desc, files in muts:
        patch_path = MUT_DIR / f'{pid}.patch'
        patch_path.write_text(make_patch(files), encoding='utf-8', newline='\n')
        out_json = MUT_DIR / f'{pid}-grade.json'
        print(f'[mutants] running {pid}: {desc}', flush=True)
        g = grade_mod.grade("candidate", str(patch_path), str(out_json))
        out_json.write_text(json.dumps(g, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')
        failed_set = set(g.get("failed_names") or [])
        new_vs_ref = sorted(failed_set - ref_failed)
        exp_info = EXPECTED_KILL[pid]
        matched_cases = [c for c in exp_info["expected_failing_cases"] if c in new_vs_ref]
        assertions = g.get("failure_assertions") or []
        matched_asserts = [a for a in assertions if any(s.lower() in a.lower() for s in exp_info["primary_assertion_substrings"])]
        replay_failed = (g.get("replay") or {}).get("verdict") not in (None, "PASS")
        case_killed = bool(new_vs_ref)
        killed_by_expected = bool(matched_cases) and bool(matched_asserts)
        killed = (case_killed or replay_failed) and killed_by_expected
        entry = {
            "id": pid, "description": desc, "patch": f"mutants/{pid}.patch",
            "grade_json": f"mutants/{pid}-grade.json",
            "injected_on": "all-green reference (patch = solution/reference.patch + single fault diff)",
            "patch_sha256": g.get("patch_sha256"),
            "killed": killed, "killed_by_test_case": case_killed,
            "cases_total": g.get("cases_total"), "cases_passed": g.get("cases_passed"), "cases_failed": g.get("cases_failed"),
            "failed_names": sorted(failed_set),
            "newly_failing_vs_reference": new_vs_ref,
            "overlaps_with_starter_failures": sorted(failed_set & st_failed),
            "expected_kill": exp_info,
            "matched_expected_cases": matched_cases,
            "matched_expected_assertions": matched_asserts[:8],
            "all_failure_assertions": assertions[:20],
            "killed_by_expected_assertion": killed_by_expected,
            "replay": g.get("replay"),
            "audit_pass": (g.get("audit") or {}).get("pass"),
        }
        results["mutants"].append(entry)
        results["killed" if killed else "survived"] += 1
        print(f"[mutants] {pid} killed={killed} new_vs_ref={new_vs_ref} matched_cases={matched_cases}", flush=True)

    results["reference_green"] = bool(ref_g.get("all_pass"))
    results["all_killed"] = (results["survived"] == 0 and results["reference_green"]
                              and all(x["killed_by_expected_assertion"] for x in results["mutants"]))
    (MUT_DIR / "results.json").write_text(json.dumps(results, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    summary = {k: results[k] for k in ("reference_green", "killed", "survived", "all_killed")}
    print(json.dumps(summary, indent=2))
    sys.exit(0 if results["all_killed"] else 1)


if __name__ == "__main__":
    main()