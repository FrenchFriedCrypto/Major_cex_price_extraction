use futures_collector::{
    archive, clock,
    config::Config,
    exchanges,
    http::Limiter,
    models::*,
    scheduler,
    storage::{self, Store},
    validation,
};
use serde_json::json;
use std::{collections::BTreeSet, path::Path, time::Duration};

const START: i64 = 1795996800000; // 2026-11-30 UTC
const STEP: i64 = 300_000;
fn config() -> Config {
    let mut c = Config::default();
    c.collector.exchanges = vec![Exchange::Bybit];
    c.collector.intervals = vec![Interval::M5, Interval::H4];
    c.storage.min_free_mib = 0;
    c.storage.row_group_rows = 2;
    c.storage.max_file_rows = 4;
    c.scheduling.four_hour_stagger_seconds = 0;
    c.validate().unwrap();
    c
}
fn candle(t: i64, close: f64) -> Candle {
    Candle {
        open_ms: t,
        open: 10.,
        high: 12.,
        low: 9.,
        close,
        volume: 1.5,
    }
}
fn market(id: &str, symbol: &str, listing: Option<i64>, delisted: bool) -> Market {
    Market::new(id.into(), symbol.into(), listing, delisted, Exchange::Bybit)
}

#[test]
fn rotating_audit_persists_cursor_and_blocks_mutation_until_repaired() {
    use futures_collector::audit;
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::open_replay(temp.path(), true).unwrap();
    let mut cfg = config();
    cfg.scheduling.audit_partitions_per_job = 1;
    cfg.scheduling.audit_series_per_job = 1;
    let now = START + 3 * STEP + 30_000;
    store
        .apply_snapshot(
            Exchange::Bybit,
            &[market("native", "AAA", Some(START), false)],
            START,
            &cfg,
        )
        .unwrap();
    scheduler::sync(&mut store, &cfg, now).unwrap();
    let mut job = scheduler::next_job(
        store.conn(),
        &cfg,
        Exchange::Bybit,
        now,
        &BTreeSet::new(),
        0,
    )
    .unwrap()
    .unwrap();
    job.span = Span::new(START + STEP, START + 2 * STEP).unwrap();
    store
        .commit_window(&cfg, &job, &[candle(job.span.start_ms, 11.)], now)
        .unwrap();
    let snapshot = archive::publish(&mut store, &cfg, now).unwrap();
    assert!(snapshot.partitions.len() >= 2);
    let a = audit::once(&store, &cfg, now).unwrap();
    let b = audit::once(&store, &cfg, now + 1).unwrap();
    assert_eq!((a.partitions, a.series), (1, 1));
    assert_eq!((b.partitions, b.series), (1, 1));
    assert_ne!(a.cursor["partition"], b.cursor["partition"]);
    assert_ne!(a.cursor["series"], b.cursor["series"]);
    let mut last = b;
    for _ in 1..snapshot.partitions.len() {
        last = audit::once(&store, &cfg, now + 2).unwrap();
    }
    assert_eq!(last.cursor["partition"], a.cursor["partition"]);
    // Inject a bad first-verified marker in every series so the next bounded
    // audit must detect it, without modifying actual candle prices.
    store
        .conn()
        .execute("UPDATE candle_series SET first_verified_ms=?", [START + 1])
        .unwrap();
    let before: String = store
        .conn()
        .query_row("SELECT audit_cursor FROM collector_runtime", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert!(audit::once(&store, &cfg, now + 3).is_err());
    let (after, alarm): (String, Option<String>) = store
        .conn()
        .query_row(
            "SELECT audit_cursor,audit_last_error FROM collector_runtime",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(before, after);
    assert!(alarm.is_some());
    assert!(archive::publish(&mut store, &cfg, now + 4).is_err());
    assert!(archive::prepare_prune(&store.root, store.conn(), &cfg, now + 4).is_err());
    store.conn().execute("UPDATE candle_series SET first_verified_ms=(SELECT min(start_ms) FROM verified_coverage v WHERE v.market_id=candle_series.market_id AND v.interval=candle_series.interval)", []).unwrap();
    audit::once(&store, &cfg, now + 5).unwrap();
    let f = store.root.join(
        &snapshot
            .partitions
            .iter()
            .find(|p| !p.files.is_empty())
            .unwrap()
            .files[0]
            .path,
    );
    let original = std::fs::read(&f).unwrap();
    let mut bad = original.clone();
    bad[10] ^= 1;
    std::fs::write(&f, bad).unwrap();
    let mut failed = false;
    for _ in 0..snapshot.partitions.len() {
        if audit::once(&store, &cfg, now + 6).is_err() {
            failed = true;
            break;
        }
    }
    assert!(failed);
    assert!(archive::publish(&mut store, &cfg, now + 7).is_err());
    std::fs::write(&f, original).unwrap();
    audit::once(&store, &cfg, now + 8).unwrap();
    assert_eq!(
        archive::verify_current(&store.root, store.conn()).unwrap(),
        snapshot
    );
}

#[test]
fn retirement_pins_and_verified_backup_restore_preserve_history_and_hot_state() {
    use futures_collector::{backup, retirement};
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let mut store = Store::open_replay(&source, true).unwrap();
    let mut cfg = config();
    cfg.storage.retirement_retain_recent = 1;
    cfg.storage.retirement_min_age_days = 1;
    let now = START + STEP + 30_000;
    store
        .apply_snapshot(
            Exchange::Bybit,
            &[market("native", "AAA", Some(START), false)],
            START,
            &cfg,
        )
        .unwrap();
    scheduler::sync(&mut store, &cfg, now).unwrap();
    let mut job = scheduler::next_job(
        store.conn(),
        &cfg,
        Exchange::Bybit,
        now,
        &BTreeSet::new(),
        0,
    )
    .unwrap()
    .unwrap();
    store
        .commit_window(&cfg, &job, &[candle(START, 11.)], now)
        .unwrap();
    let first = archive::publish(&mut store, &cfg, now).unwrap();
    let pin = retirement::pin(&source, Some(&first.snapshot_id)).unwrap();
    job.kind = JobKind::Revision;
    store
        .commit_window(&cfg, &job, &[candle(START, 10.5)], now + 1)
        .unwrap();
    let second = archive::publish(&mut store, &cfg, now + 1).unwrap();
    let later = now + 3 * 86_400_000;
    let plan = retirement::plan(&source, &cfg, later).unwrap();
    assert_eq!(
        plan["protected_snapshots"][&first.snapshot_id],
        json!(["reader_pin"])
    );
    assert_eq!(plan["candidate_files"], json!([]));
    // A third, unpublished revision must survive the logical SQLite copy.
    let revision = store
        .commit_window(&cfg, &job, &[candle(START, 10.25)], now + 2)
        .unwrap();
    assert!(revision > second.high_water_revision);
    let dest = temp.path().join("backup");
    let manifest = backup::create(&store, &dest).unwrap();
    assert_eq!(manifest.snapshot_count, 2);
    assert_eq!(backup::verify(&dest).unwrap(), manifest);
    assert!(backup::create(&store, &dest).is_err());
    assert!(backup::create(&store, &source.join("nested")).is_err());
    let restored = temp.path().join("restored");
    backup::restore(&dest, &restored).unwrap();
    assert!(backup::restore(&dest, &restored).is_err());
    let mut recovered = Store::open_replay(&restored, false).unwrap();
    assert_eq!(
        archive::verify_current(&restored, recovered.conn()).unwrap(),
        second
    );
    assert_eq!(retirement::plan(&restored, &cfg, later).unwrap(), plan);
    let value: f64 = recovered
        .conn()
        .query_row(
            "SELECT close FROM hot_candles WHERE revision=?",
            [revision],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(value, 10.25);
    retirement::release(&restored, pin["pin_id"].as_str().unwrap()).unwrap();
    let unpinned = retirement::plan(&restored, &cfg, later).unwrap();
    assert_eq!(unpinned["candidate_snapshots"], json!([first.snapshot_id]));
    assert!(!unpinned["candidate_files"].as_array().unwrap().is_empty());
    assert_eq!(retirement::plan(&source, &cfg, later).unwrap(), plan);
    assert!(
        restored
            .join(
                &first
                    .partitions
                    .iter()
                    .find(|p| !p.files.is_empty())
                    .unwrap()
                    .files[0]
                    .path
            )
            .exists()
    );
    let after = archive::publish(&mut recovered, &cfg, now + 3).unwrap();
    assert_eq!(after.high_water_revision, revision);
    let bad = dest.join("metadata/published_manifest.json");
    let original = std::fs::read(&bad).unwrap();
    std::fs::write(&bad, b"tampered").unwrap();
    assert!(backup::verify(&dest).is_err());
    let bad_dest = temp.path().join("bad-restore");
    assert!(backup::restore(&dest, &bad_dest).is_err());
    assert!(!bad_dest.exists());
    std::fs::write(&bad, original).unwrap();
    assert_eq!(backup::verify(&dest).unwrap(), manifest);
    // No unmanifested SQLite sidecar may affect a supposedly frozen backup.
    let sidecar = dest.join("metadata/state.sqlite-wal");
    std::fs::write(&sidecar, b"unexpected WAL").unwrap();
    assert!(backup::verify(&dest).is_err());
    std::fs::remove_file(sidecar).unwrap();
    assert_eq!(backup::verify(&dest).unwrap(), manifest);
}

#[test]
fn python_config_compatible() {
    let c = Config::load(
        Path::new("../../get_futures_data/collector.toml"),
        Some(Path::new("data/test")),
    )
    .unwrap();
    assert_eq!(c.collector.intervals, [Interval::M5, Interval::H4]);
    assert_eq!(c.collector.exchanges, Exchange::ALL);
    assert_eq!(Config::default().collector.exchanges, Exchange::ALL);
    assert_eq!(c.scheduling.rate_budgets[&Exchange::Hyperliquid], 1020);
    assert_eq!(c.scheduling.rate_budgets[&Exchange::Bybit], 4);
    assert_eq!(Config::default().scheduling.rate_budgets[&Exchange::Bybit], 4);
    let mut bad = c.clone();
    bad.scheduling.rate_budgets.insert(Exchange::Bybit, 9);
    assert!(bad.validate().is_err());
    let mut bad = c.clone();
    bad.collector.intervals.push(Interval::H8);
    assert!(bad.validate().is_err());
    assert_eq!(c.batch_limit(Exchange::Bitget, Interval::Month), 2);
}
#[test]
fn calendar_grid_and_settlement() {
    let leap = clock::month_start(2024, 2).unwrap();
    let march = clock::month_start(2024, 3).unwrap();
    assert_eq!(march - leap, 29 * 86_400_000);
    assert_eq!(clock::advance(Interval::Month, leap, 1).unwrap(), march);
    assert_eq!(
        clock::floor(Interval::W1, START + 86_400_000).unwrap(),
        START
    );
    assert_eq!(
        clock::settled(Interval::M5, START + STEP + 29_999, 30_000).unwrap(),
        START
    );
    assert_eq!(
        clock::settled(Interval::M5, START + STEP + 30_000, 30_000).unwrap(),
        START + STEP
    );
}

#[test]
fn hourly_five_minute_live_batches_preserve_every_bar() {
    let root = tempfile::tempdir().unwrap();
    let mut store = Store::open_replay(root.path(), true).unwrap();
    let mut cfg = Config::load(Path::new("config.toml"), Some(root.path())).unwrap();
    assert_eq!(cfg.scheduling.five_minute_live_cadence_seconds, 3600);
    cfg.collector.exchanges = vec![Exchange::Bybit];
    cfg.collector.intervals = vec![Interval::M5];
    cfg.scheduling.revision_enabled = false;
    cfg.validate().unwrap();
    let hour = 12 * STEP;
    let delay = cfg.delay_ms();
    let next = |store: &Store, at| {
        scheduler::next_job(
            store.conn(),
            &cfg,
            Exchange::Bybit,
            at,
            &BTreeSet::new(),
            0,
        )
        .unwrap()
    };

    store
        .apply_snapshot(
            Exchange::Bybit,
            &[market("native", "AAA", Some(START), false)],
            START,
            &cfg,
        )
        .unwrap();
    // No requests for newly closed 5m candles before the hourly boundary.
    for now in [START + STEP + delay, START + hour + delay - 1] {
        scheduler::sync(&mut store, &cfg, now).unwrap();
        assert!(next(&store, now).is_none());
    }
    let first_at = START + hour + delay;
    scheduler::sync(&mut store, &cfg, first_at).unwrap();
    let first = next(&store, first_at).unwrap();
    assert_eq!(first.kind, JobKind::Live);
    assert_eq!(first.span, Span::new(START, START + hour).unwrap());
    let candles = (0..12)
        .map(|n| candle(START + n * STEP, 11.))
        .collect::<Vec<_>>();
    store
        .commit_window(&cfg, &first, &candles, first_at)
        .unwrap();

    // Neither live nor repair jobs should request the not-yet-due next hour.
    for now in [first_at + STEP, first_at + hour - 1] {
        scheduler::sync(&mut store, &cfg, now).unwrap();
        assert!(next(&store, now).is_none());
        assert!(
            scheduler::gaps(store.conn(), first.market_id, Interval::M5)
                .unwrap()
                .is_empty()
        );
    }
    let second_at = first_at + hour;
    scheduler::sync(&mut store, &cfg, second_at).unwrap();
    let second = next(&store, second_at).unwrap();
    assert_eq!(second.kind, JobKind::Live);
    assert_eq!(
        second.span,
        Span::new(START + hour - STEP, START + 2 * hour).unwrap()
    );
    // Failed overlap must not turn the retry into a single-candle request.
    scheduler::record_failure(
        &mut store,
        &cfg,
        &second,
        second_at,
        "partial",
        "incomplete",
    )
    .unwrap();
    let retry_at = second_at + 5_000;
    let retry = next(&store, retry_at).unwrap();
    assert_eq!(retry.kind, JobKind::Live);
    assert_eq!(
        retry.span,
        Span::new(START + hour, START + 2 * hour).unwrap()
    );
    let candles = (12..24)
        .map(|n| candle(START + n * STEP, 11.))
        .collect::<Vec<_>>();
    store
        .commit_window(&cfg, &retry, &candles, retry_at)
        .unwrap();
    assert_eq!(
        storage::coverage(store.conn(), first.market_id, Interval::M5).unwrap(),
        [Span::new(START, START + 2 * hour).unwrap()]
    );
    assert!(
        scheduler::gaps(store.conn(), first.market_id, Interval::M5)
            .unwrap()
            .is_empty()
    );
    assert!(next(&store, retry_at).is_none());

    // After downtime, collect the latest hour first, then repair the missed hour.
    let restart_at = START + 4 * hour + delay;
    scheduler::sync(&mut store, &cfg, restart_at).unwrap();
    let live = next(&store, restart_at).unwrap();
    assert_eq!(live.kind, JobKind::Live);
    assert_eq!(
        live.span,
        Span::new(START + 3 * hour - STEP, START + 4 * hour).unwrap()
    );
    let candles = (35..48)
        .map(|n| candle(START + n * STEP, 11.))
        .collect::<Vec<_>>();
    store
        .commit_window(&cfg, &live, &candles, restart_at)
        .unwrap();
    let repair = next(&store, restart_at).unwrap();
    assert_eq!(repair.kind, JobKind::Repair);
    assert_eq!(
        repair.span,
        Span::new(START + 2 * hour, START + 3 * hour - STEP).unwrap()
    );
    let candles = (24..35)
        .map(|n| candle(START + n * STEP, 11.))
        .collect::<Vec<_>>();
    store
        .commit_window(&cfg, &repair, &candles, restart_at)
        .unwrap();
    assert_eq!(
        storage::coverage(store.conn(), first.market_id, Interval::M5).unwrap(),
        [Span::new(START, START + 4 * hour).unwrap()]
    );
    assert!(next(&store, restart_at).is_none());

    // The 4h schedule and batch size are unchanged.
    assert_eq!(
        cfg.live_target(Interval::H4, START + 4 * hour + delay)
            .unwrap(),
        START + 4 * hour
    );
    assert_eq!(cfg.live_batch_candles(Exchange::Bybit, Interval::H4), 2);
}

#[test]
fn hourly_live_cadence_requires_a_complete_group() {
    let mut cfg = config();
    cfg.scheduling.five_minute_live_cadence_seconds = 3600;
    cfg.scheduling.batch_candles.insert(Exchange::Bybit, 11);
    assert!(cfg.validate().is_err());
    cfg.scheduling.batch_candles.insert(Exchange::Bybit, 12);
    assert!(cfg.validate().is_ok());
    assert_eq!(cfg.live_batch_candles(Exchange::Bybit, Interval::M5), 12);
    cfg.scheduling.five_minute_live_cadence_seconds = 1500;
    assert!(cfg.validate().is_err());
}
#[test]
fn exact_validation() {
    let span = Span::new(START, START + 2 * STEP).unwrap();
    let now = span.end_ms + 30_000;
    let a = candle(START, 11.);
    let b = candle(START + STEP, 11.);
    assert_eq!(
        validation::validate_window(
            &[b.clone(), a.clone(), a.clone()],
            Interval::M5,
            span,
            now,
            30_000,
            5
        )
        .unwrap(),
        [a.clone(), b.clone()]
    );
    assert!(validation::validate_window(&[a.clone()], Interval::M5, span, now, 30_000, 5).is_err());
    assert!(
        validation::validate_window(
            &[a.clone(), b.clone(), candle(START, 10.)],
            Interval::M5,
            span,
            now,
            30_000,
            5
        )
        .is_err()
    );
    let mut n = a.clone();
    n.volume = f64::NAN;
    assert!(
        validation::validate_window(&[n, b.clone()], Interval::M5, span, now, 30_000, 5).is_err()
    );
    assert!(validation::validate_window(&[a, b], Interval::M5, span, now - 1, 30_000, 5).is_err());
}
#[test]
fn native_requests_and_strict_volume() {
    let c = config();
    let span = Span::new(START, START + STEP).unwrap();
    let m = exchanges::candle_request(&c, Exchange::Mexc, "AAA_USDT", Interval::M5, span).unwrap();
    assert_eq!(m.query["start"], (START / 1000).to_string());
    assert_eq!(m.query["end"], ((span.end_ms - 1) / 1000).to_string());
    let b = exchanges::candle_request(&c, Exchange::Bitget, "AAAUSDT", Interval::M5, span).unwrap();
    assert_eq!(b.query["endTime"], span.end_ms.to_string());
    let hl =
        exchanges::candle_request(&c, Exchange::Hyperliquid, "AAA", Interval::M5, span).unwrap();
    assert_eq!(hl.weight, 104);
    assert_eq!(hl.body.unwrap()["req"]["endTime"], json!(span.end_ms));
    let row = |t| json!({"s":"AAA","i":"5m","t":t,"T":t+STEP-1,"o":"10","h":"12","l":"9","c":"10","v":"1"});
    let payload = json!([row(START), row(span.end_ms), row(span.end_ms + STEP)]);
    let rows = exchanges::parse_candle_window(
        Exchange::Hyperliquid,
        "AAA",
        Interval::M5,
        span,
        &payload,
    )
    .unwrap();
    assert_eq!(
        rows.iter().map(|r| r.open_ms).collect::<Vec<_>>(),
        vec![START, span.end_ms + STEP]
    );
    let payload = json!({"retCode":0,"result":{"list":[[START,"10","12","9","11","5","42"]]}});
    assert_eq!(
        exchanges::parse_candles(Exchange::Bybit, "AAA", Interval::M5, &payload).unwrap()[0].volume,
        42.
    );
    let bad = json!({"retCode":0,"result":{"list":[[START,"10","12","9","11","5"]]}});
    assert!(exchanges::parse_candles(Exchange::Bybit, "AAA", Interval::M5, &bad).is_err());
    let bad = json!({"success":true,"data":{"time":[START/1000],"open":[10],"high":[12],"low":[9],"close":[11],"vol":[5]}});
    assert!(exchanges::parse_candles(Exchange::Mexc, "AAA", Interval::M5, &bad).is_err());
}
#[test]
fn complete_discovery_pagination() {
    let row = json!({"symbol":"AAAUSDT","quoteCoin":"USDT","settleCoin":"USDT","contractType":"LinearPerpetual","status":"Trading","launchTime":START});
    let page = json!({"retCode":0,"result":{"list":[row],"nextPageCursor":"again"}});
    assert!(exchanges::parse_discovery(Exchange::Bybit, &[page.clone()]).is_err());
    assert!(exchanges::parse_discovery(Exchange::Bybit, &[page.clone(), page]).is_err());
}
#[test]
fn lifecycle_and_confirmation() {
    let t = tempfile::tempdir().unwrap();
    let mut store = Store::open_replay(t.path(), true).unwrap();
    let mut c = config();
    c.market_discovery.max_universe_change_percent = 20;
    let a = market("old", "AAA", Some(START), false);
    let b = market("b", "BBB", Some(START), false);
    assert!(
        store
            .apply_snapshot(Exchange::Bybit, &[a.clone(), b.clone()], START, &c)
            .unwrap()
            .accepted
    );
    let result = store
        .apply_snapshot(Exchange::Bybit, &[b.clone()], START + 1, &c)
        .unwrap();
    assert!(!result.accepted);
    assert_eq!(
        storage::active_markets(store.conn(), Exchange::Bybit)
            .unwrap()
            .len(),
        2
    );
    assert!(
        store
            .apply_snapshot(Exchange::Bybit, &[b.clone()], START + 300001, &c)
            .unwrap()
            .accepted
    );
    let old = storage::active_markets(store.conn(), Exchange::Bybit).unwrap();
    assert_eq!(
        old.iter().find(|m| m.symbol == "AAA").unwrap().status,
        "suspect"
    );
}
#[test]
fn transactional_repair_publish_and_recover() {
    let t = tempfile::tempdir().unwrap();
    let mut store = Store::open_replay(t.path(), true).unwrap();
    let c = config();
    let now = START + 3 * STEP + 30_000;
    store
        .apply_snapshot(
            Exchange::Bybit,
            &[market("native-a", "AAA", Some(START), false)],
            START,
            &c,
        )
        .unwrap();
    scheduler::sync(&mut store, &c, now).unwrap();
    let job = scheduler::next_job(store.conn(), &c, Exchange::Bybit, now, &BTreeSet::new(), 0)
        .unwrap()
        .unwrap();
    assert_eq!(job.kind, JobKind::Live);
    assert_eq!(job.span, Span::new(START + STEP, START + 3 * STEP).unwrap());
    assert!(
        store
            .commit_window(&c, &job, &[candle(job.span.start_ms, 11.)], now)
            .is_err()
    );
    assert!(
        storage::coverage(store.conn(), job.market_id, job.interval)
            .unwrap()
            .is_empty()
    );
    scheduler::record_failure(&mut store, &c, &job, now, "partial", "missing").unwrap();
    let later = now + 5000;
    let retry = scheduler::next_job(
        store.conn(),
        &c,
        Exchange::Bybit,
        later,
        &BTreeSet::new(),
        0,
    )
    .unwrap()
    .unwrap();
    assert_eq!(retry.span.start_ms, START + 2 * STEP);
    store
        .commit_window(&c, &retry, &[candle(retry.span.start_ms, 11.)], later)
        .unwrap();
    let first = archive::publish(&mut store, &c, later).unwrap();
    assert_eq!(first.partitions[0].row_count, 1);
    let mut correction = retry.clone();
    correction.kind = JobKind::Revision;
    store
        .commit_window(
            &c,
            &correction,
            &[candle(retry.span.start_ms, 10.5)],
            later + 1,
        )
        .unwrap();
    let next = archive::publish(&mut store, &c, later + 1).unwrap();
    assert_eq!(next.partitions[0].row_count, 1);
    assert_ne!(
        first.partitions[0].generation,
        next.partitions[0].generation
    );
    assert!(store.root.join(&first.partitions[0].files[0].path).exists());
    assert_eq!(
        archive::verify_current(&store.root, store.conn()).unwrap(),
        next
    );
    std::fs::remove_file(store.root.join("metadata/published_manifest.json")).unwrap();
    assert!(archive::verify_current(&store.root, store.conn()).is_err());
    archive::recover(&store).unwrap();
    assert_eq!(
        archive::verify_current(&store.root, store.conn()).unwrap(),
        next
    );
}

#[test]
fn strictly_nonoverlapping_live_tail_appends_without_rewriting() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::open_replay(temp.path(), true).unwrap();
    let cfg = config();
    let now = START + STEP + 30_000;
    store
        .apply_snapshot(
            Exchange::Bybit,
            &[market("native", "AAA", Some(START), false)],
            START,
            &cfg,
        )
        .unwrap();
    scheduler::sync(&mut store, &cfg, now).unwrap();
    let mut job = scheduler::next_job(
        store.conn(),
        &cfg,
        Exchange::Bybit,
        now,
        &BTreeSet::new(),
        0,
    )
    .unwrap()
    .unwrap();
    store
        .commit_window(&cfg, &job, &[candle(START, 11.)], now)
        .unwrap();
    let first = archive::publish(&mut store, &cfg, now).unwrap();
    let old = first.partitions[0].files[0].clone();
    let second_now = now + STEP;
    scheduler::sync(&mut store, &cfg, second_now).unwrap();
    job.span = Span::new(START + STEP, START + 2 * STEP).unwrap();
    store
        .commit_window(&cfg, &job, &[candle(START + STEP, 11.)], second_now)
        .unwrap();
    let second = archive::publish(&mut store, &cfg, second_now).unwrap();
    assert_eq!(second.partitions[0].row_count, 2);
    assert_eq!(second.partitions[0].files.len(), 2);
    assert_eq!(second.partitions[0].files[0], old);
    // A revision inside the old range must replace the active generation,
    // not append an overlapping copy. Older immutable files stay present.
    job.span = Span::new(START, START + STEP).unwrap();
    job.kind = JobKind::Revision;
    store
        .commit_window(&cfg, &job, &[candle(START, 10.5)], second_now + 1)
        .unwrap();
    let corrected = archive::publish(&mut store, &cfg, second_now + 1).unwrap();
    assert_eq!(corrected.partitions[0].row_count, 2);
    assert_eq!(corrected.partitions[0].files.len(), 1);
    assert_ne!(corrected.partitions[0].files[0], old);
    assert!(store.root.join(&old.path).exists());
    archive::verify_current(&store.root, store.conn()).unwrap();
}

#[test]
fn eligible_empty_segments_are_explicit_and_unbacked_coverage_is_rejected() {
    let root = tempfile::tempdir().unwrap();
    let mut store = Store::open_replay(root.path(), true).unwrap();
    let mut cfg = config();
    cfg.collector.intervals = vec![Interval::M5];
    // The real migration revealed that Python emits explicit uncovered
    // current/previous UTC months even if no hot candle exists.
    let listing = clock::month_start(2026, 10).unwrap();
    let now = clock::month_start(2026, 12).unwrap() + 2 * 86_400_000;
    store
        .apply_snapshot(
            Exchange::Bybit,
            &[market("native", "AAA", Some(listing), false)],
            listing,
            &cfg,
        )
        .unwrap();
    let published = archive::publish(&mut store, &cfg, now).unwrap();
    assert_eq!(published.partitions.len(), 2);
    assert_eq!(published.partitions[0].part.month, 11);
    assert!(published.partitions[0].compacted);
    assert_eq!(published.partitions[1].part.month, 12);
    assert!(!published.partitions[1].compacted);
    for p in &published.partitions {
        assert_eq!(p.row_count, 0);
        assert!(p.files.is_empty());
        assert_eq!(p.coverage["status"], "partial");
    }
    assert!(!archive::is_due(store.conn(), &cfg, now, true).unwrap());
    // Inject a synthetic catalog inconsistency in the isolated fixture:
    // verified coverage in an older month but no corresponding price data.
    let m = storage::active_markets(store.conn(), Exchange::Bybit)
        .unwrap()
        .remove(0);
    store
        .conn()
        .execute(
            "INSERT INTO verified_coverage VALUES (?,?,?,?)",
            rusqlite::params![m.id, "5m", listing, listing + STEP],
        )
        .unwrap();
    assert!(archive::publish(&mut store, &cfg, now + 1).is_err());
    assert_eq!(
        archive::verify_current(&store.root, store.conn()).unwrap(),
        published
    );
}

#[test]
fn nonzero_revision_cannot_use_legacy_second_precision_close() {
    let root = tempfile::tempdir().unwrap();
    let mut store = Store::open_replay(root.path(), true).unwrap();
    let mut cfg = config();
    cfg.collector.intervals = vec![Interval::M5];
    let now = START + STEP + 30_000;
    store
        .apply_snapshot(
            Exchange::Bybit,
            &[market("native", "AAA", Some(START), false)],
            START,
            &cfg,
        )
        .unwrap();
    scheduler::sync(&mut store, &cfg, now).unwrap();
    let job = scheduler::next_job(
        store.conn(),
        &cfg,
        Exchange::Bybit,
        now,
        &BTreeSet::new(),
        0,
    )
    .unwrap()
    .unwrap();
    store
        .commit_window(&cfg, &job, &[candle(START, 11.)], now)
        .unwrap();
    // A second-resolution migrated close is legal only at revision zero.
    store
        .conn()
        .execute("UPDATE hot_candles SET close_ms=?", [START + STEP - 1000])
        .unwrap();
    assert!(archive::publish(&mut store, &cfg, now).is_err());
    assert!(!store.root.join("metadata/published_manifest.json").exists());
}
#[test]
fn refuse_foreign_root() {
    let t = tempfile::tempdir().unwrap();
    std::fs::write(t.path().join("legacy.db"), b"keep").unwrap();
    assert!(Store::open_replay(t.path(), true).is_err());
    assert_eq!(std::fs::read(t.path().join("legacy.db")).unwrap(), b"keep");
}
#[tokio::test]
async fn weighted_reservations_and_cooldown() {
    let l = Limiter::new(104, Duration::from_millis(30));
    let id = l.reserve(104).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(5), l.reserve(1))
            .await
            .is_err()
    );
    l.reduce(id, 20).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(10), l.reserve(1))
            .await
            .is_ok()
    );
    l.cooldown(Duration::from_millis(25)).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(5), l.reserve(1))
            .await
            .is_err()
    );
}

#[test]
fn prepared_snapshot_and_exact_eviction_preserve_unpublished_revision() {
    let temp = tempfile::tempdir().unwrap();
    let mut s = Store::open_replay(temp.path(), true).unwrap();
    let cfg = config();
    let now = START + STEP + 30_000;
    s.apply_snapshot(
        Exchange::Bybit,
        &[market("native", "AAA", Some(START), false)],
        START,
        &cfg,
    )
    .unwrap();
    scheduler::sync(&mut s, &cfg, now).unwrap();
    let j = scheduler::next_job(s.conn(), &cfg, Exchange::Bybit, now, &BTreeSet::new(), 0)
        .unwrap()
        .unwrap();
    s.commit_window(&cfg, &j, &[candle(START, 11.)], now)
        .unwrap();
    let reader = storage::open_readonly(&s.root).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    let prepared = archive::prepare(&s.root, &reader, &cfg, now, true).unwrap();
    drop(reader);
    s.commit_window(&cfg, &j, &[candle(START, 10.5)], now + 1)
        .unwrap();
    let old = archive::commit(&mut s, prepared).unwrap();
    assert_eq!(old.high_water_revision, 1);
    let future = now + 3 * 86_400_000;
    assert_eq!(archive::prune(&mut s, &cfg, future).unwrap(), 0);
    let fresh = archive::publish(&mut s, &cfg, future).unwrap();
    assert_eq!(fresh.high_water_revision, 2);
    assert_eq!(archive::prune(&mut s, &cfg, future).unwrap(), 1);
    assert_eq!(
        storage::coverage(s.conn(), j.market_id, j.interval).unwrap(),
        [j.span]
    );
    assert_eq!(archive::verify_current(&s.root, s.conn()).unwrap(), fresh);
}

#[derive(Clone)]
struct MockProvider;
impl futures_collector::service::Provider for MockProvider {
    async fn discover(&self, _: Exchange) -> anyhow::Result<Vec<Market>> {
        Ok(vec![market("native", "AAA", Some(START), false)])
    }
    async fn fetch(&self, _: &Config, job: &Job) -> FetchOutcome {
        FetchOutcome::Success {
            rows: clock::expected(job.interval, job.span, 10000)
                .unwrap()
                .into_iter()
                .map(|t| candle(t, 11.))
                .collect(),
        }
    }
}

struct OneFailingExchange;
impl futures_collector::service::Provider for OneFailingExchange {
    async fn discover(&self, e: Exchange) -> anyhow::Result<Vec<Market>> {
        Ok(vec![Market::new(
            "native".into(),
            "AAA".into(),
            Some(START),
            false,
            e,
        )])
    }
    async fn fetch(&self, _: &Config, job: &Job) -> FetchOutcome {
        if job.exchange == Exchange::Bybit {
            FetchOutcome::RetryableFailure {
                reason: "injected HTTP 429".into(),
            }
        } else {
            FetchOutcome::Success {
                rows: clock::expected(job.interval, job.span, 10_000)
                    .unwrap()
                    .into_iter()
                    .map(|t| candle(t, 11.))
                    .collect(),
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn service_failure_isolated_and_retry_durable_through_restart() {
    let temp = tempfile::tempdir().unwrap();
    let mut s = Store::open_replay(temp.path(), true).unwrap();
    let mut cfg = config();
    cfg.collector.exchanges = vec![Exchange::Bybit, Exchange::Bitget];
    cfg.collector.intervals = vec![Interval::M5];
    cfg.scheduling.poll_milliseconds = 20;
    let now = START + 2 * STEP + 30_000;
    futures_collector::service::run_with_provider(
        &mut s,
        &cfg,
        std::sync::Arc::new(OneFailingExchange),
        || now,
        async { tokio::time::sleep(Duration::from_millis(1800)).await },
    )
    .await
    .unwrap();
    let bad = storage::active_markets(s.conn(), Exchange::Bybit).unwrap()[0].id;
    let good = storage::active_markets(s.conn(), Exchange::Bitget).unwrap()[0].id;
    assert!(
        storage::coverage(s.conn(), bad, Interval::M5)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        storage::coverage(s.conn(), good, Interval::M5).unwrap(),
        [Span::new(START, START + 2 * STEP).unwrap()]
    );
    let (result, failures, retry): (String, i64, i64) = s.conn().query_row("SELECT last_result,failed_jobs,live_next_attempt_ms FROM candle_series WHERE market_id=?", [bad], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!(result, "retryable");
    assert!(failures > 0 && retry > now);
    drop(s);
    let mut s = Store::open_replay(temp.path(), false).unwrap();
    assert!(
        storage::coverage(s.conn(), bad, Interval::M5)
            .unwrap()
            .is_empty()
    );
    assert!(
        scheduler::next_job(s.conn(), &cfg, Exchange::Bybit, now, &BTreeSet::new(), 0)
            .unwrap()
            .is_none()
    );
    // Retry after durable cooldown using a successful provider, with no live network.
    futures_collector::service::run_with_provider(
        &mut s,
        &cfg,
        std::sync::Arc::new(MockProvider),
        || retry + 1,
        async { tokio::time::sleep(Duration::from_millis(1800)).await },
    )
    .await
    .unwrap();
    assert!(
        !storage::coverage(s.conn(), bad, Interval::M5)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn low_disk_preflight_leaves_committed_pointer_unchanged() {
    let temp = tempfile::tempdir().unwrap();
    let mut s = Store::open_replay(temp.path(), true).unwrap();
    let cfg = config();
    let now = START + STEP + 30_000;
    s.apply_snapshot(
        Exchange::Bybit,
        &[market("native", "AAA", Some(START), false)],
        START,
        &cfg,
    )
    .unwrap();
    scheduler::sync(&mut s, &cfg, now).unwrap();
    let j = scheduler::next_job(s.conn(), &cfg, Exchange::Bybit, now, &BTreeSet::new(), 0)
        .unwrap()
        .unwrap();
    s.commit_window(&cfg, &j, &[candle(START, 11.)], now)
        .unwrap();
    let m = archive::publish(&mut s, &cfg, now).unwrap();
    s.commit_window(&cfg, &j, &[candle(START, 10.5)], now + 1)
        .unwrap();
    let mut low = cfg.clone();
    let capacity = fs2::available_space(&s.root).unwrap();
    low.storage.min_free_mib = u32::try_from(capacity / (1024 * 1024) + 1).unwrap();
    assert!(archive::publish(&mut s, &low, now + 1).is_err());
    assert_eq!(archive::verify_current(&s.root, s.conn()).unwrap(), m);
    assert!(
        archive::publish(&mut s, &cfg, now + 2)
            .unwrap()
            .high_water_revision
            > m.high_water_revision
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn continuous_mock_service_and_snapshot_protocol() {
    let temp = tempfile::tempdir().unwrap();
    let mut s = Store::open_replay(temp.path(), true).unwrap();
    let root = s.root.clone();
    let mut cfg = config();
    cfg.collector.intervals = vec![Interval::M5];
    cfg.scheduling.poll_milliseconds = 20;
    let now = START + 2 * STEP + 30_000;
    let service = futures_collector::service::run_with_provider(
        &mut s,
        &cfg,
        std::sync::Arc::new(MockProvider),
        || now,
        async { tokio::time::sleep(Duration::from_millis(1800)).await },
    );
    let request = async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        tokio::task::spawn_blocking(move || {
            futures_collector::maintenance::request_snapshot(&root, Duration::from_secs(2))
        })
        .await
        .unwrap()
        .unwrap()
    };
    let (outcome, response) = tokio::join!(service, request);
    outcome.unwrap();
    assert_eq!(response["status"], "published");
    let snapshot = archive::verify_current(&s.root, s.conn()).unwrap();
    assert_eq!(
        snapshot.partitions.iter().map(|p| p.row_count).sum::<u64>(),
        2
    );
    let stopped: Option<i64> = s
        .conn()
        .query_row(
            "SELECT stopped_ms FROM collector_runtime WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stopped, Some(now));
}

#[tokio::test]
async fn persistent_budget_survives_a_new_limiter_instance() {
    let temp = tempfile::tempdir().unwrap();
    let store = Store::open_replay(temp.path(), true).unwrap();
    let a = futures_collector::rate_limit::PersistentLimiter::new(
        &store.root,
        "hyperliquid",
        104,
        Duration::from_secs(60),
    )
    .unwrap();
    let id = a.reserve(104).await.unwrap();
    let b = futures_collector::rate_limit::PersistentLimiter::new(
        &store.root,
        "hyperliquid",
        1140,
        Duration::from_secs(60),
    )
    .unwrap();
    // A different cap must preserve the same reservation history and cooldown.
    let raw: serde_json::Value = serde_json::from_slice(
        &std::fs::read(store.root.join("rate-limits/hyperliquid.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(raw["events"][0]["id"], id);
    assert_eq!(raw["events"][0]["weight"], 104);
    let same = futures_collector::rate_limit::PersistentLimiter::new(
        &store.root,
        "hyperliquid",
        104,
        Duration::from_secs(60),
    )
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), same.reserve(1))
            .await
            .is_err()
    );
    b.reduce(&id, 20).await.unwrap();
    assert!(same.reserve(1).await.is_ok());
    b.cooldown(Duration::from_secs(2)).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), same.reserve(1))
            .await
            .is_err()
    );
}

/// This deliberately exceeds the previous one-million-row in-memory limit.
/// It is a separate opt-in synthetic benchmark, not any of the real 43 DBs.
#[test]
#[ignore = "million-row disk-backed publication benchmark"]
fn large_partition_spill() {
    let started = std::time::Instant::now();
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::open_replay(temp.path(), true).unwrap();
    let mut cfg = config();
    cfg.collector.intervals = vec![Interval::M5];
    cfg.storage.archive_memory_mib = 128;
    cfg.storage.row_group_rows = 4096;
    cfg.storage.max_file_rows = 200_000;
    cfg.validate().unwrap();
    let start = clock::month_start(2026, 11).unwrap();
    let end = start + 8200 * STEP;
    let now = end + 30_000;
    let markets = (0..128)
        .map(|id| {
            market(
                &format!("native-{id:03}"),
                &format!("SYM{id:03}"),
                Some(start),
                false,
            )
        })
        .collect::<Vec<_>>();
    store
        .apply_snapshot(Exchange::Bybit, &markets, start, &cfg)
        .unwrap();
    // Bulk-generate canonical candles and proven complete coverage in this
    // synthetic fixture. The production writer is never bypassed by the CLI.
    let db = store.conn();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    db.execute("UPDATE candle_revision SET revision=1", [])
        .unwrap();
    db.execute("WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<8199) INSERT INTO hot_candles SELECT m.id,'5m',?+i*300000,?+(i+1)*300000-1,m.symbol,10.,12.,9.,11.,1.5,1 FROM markets m CROSS JOIN n",rusqlite::params![start,start]).unwrap();
    db.execute(
        "INSERT INTO verified_coverage SELECT id,'5m',?,? FROM markets",
        rusqlite::params![start, end],
    )
    .unwrap();
    db.execute_batch("COMMIT").unwrap();
    scheduler::sync(&mut store, &cfg, now).unwrap();
    let fixture_seconds = started.elapsed().as_secs_f64();
    let before_publish = std::time::Instant::now();
    let manifest = archive::publish(&mut store, &cfg, now).unwrap();
    let publish_seconds = before_publish.elapsed().as_secs_f64();
    let p = &manifest.partitions[0];
    assert_eq!(p.row_count, 1_049_600);
    assert_eq!(p.files.len(), 6);
    assert_eq!(p.coverage["verified_rows"], 1_049_600);
    archive::verify_current(&store.root, store.conn()).unwrap();
    let one = storage::active_markets(store.conn(), Exchange::Bybit)
        .unwrap()
        .remove(0);
    let job = Job {
        exchange: Exchange::Bybit,
        market_id: one.id,
        native_id: one.native_id,
        symbol: one.symbol,
        interval: Interval::M5,
        span: Span::new(start, start + STEP).unwrap(),
        kind: JobKind::Revision,
    };
    store
        .commit_window(&cfg, &job, &[candle(start, 10.5)], now + 1)
        .unwrap();
    let correction_started = std::time::Instant::now();
    let corrected = archive::publish(&mut store, &cfg, now + 1).unwrap();
    let correction_seconds = correction_started.elapsed().as_secs_f64();
    assert_eq!(corrected.partitions[0].row_count, p.row_count);
    assert_ne!(corrected.partitions[0].generation, p.generation);
    assert_eq!(corrected.high_water_revision, 2);
    archive::verify_current(&store.root, store.conn()).unwrap();
    let eviction = std::time::Instant::now();
    let deleted = archive::prune(&mut store, &cfg, now + 3 * 86_400_000).unwrap();
    assert_eq!(deleted, 1_049_600);
    assert_eq!(
        storage::coverage(store.conn(), job.market_id, Interval::M5).unwrap(),
        [Span::new(start, end).unwrap()]
    );
    println!(
        "1,049,600 synthetic rows; 128 MiB configuration; setup {:.2}s, publish {:.2}s, correction {:.2}s, exact eviction {:.2}s, total {:.2}s",
        fixture_seconds,
        publish_seconds,
        correction_seconds,
        eviction.elapsed().as_secs_f64(),
        started.elapsed().as_secs_f64()
    );
}
