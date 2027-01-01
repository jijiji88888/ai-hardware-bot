import datetime as dt
import logging
import os
import sys
import tempfile
import threading
import unittest
from urllib.parse import parse_qs, urlsplit
from unittest.mock import MagicMock, patch

import app


class TestHardwareBotResilience(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "test.db")
        app.DB_PATH = self.db_path
        if hasattr(app._thread_local, "conn"):
            try:
                app._thread_local.conn.close()
            except Exception:
                pass
            app._thread_local.conn = None
        app.CANDIDATE_QUEUE.clear()
        app.SEEN_URLS_CACHE.clear()
        app.SEEN_FINGERPRINTS_CACHE.clear()
        app.FEED_FAILURE_STATE.clear()
        app._llm_backoff_until = None
        app._llm_consecutive_outages = 0
        app._last_llm_outage_alert_at = None
        app._llm_outage_announced = False
        app._last_verdict_at = None
        app._last_arxiv_fetch_at = None
        app.init_db()

    def tearDown(self):
        if hasattr(app._thread_local, "conn") and app._thread_local.conn is not None:
            app._thread_local.conn.close()
            app._thread_local.conn = None
        self.tmpdir.cleanup()

    def test_redact_secrets_strips_telegram_token_url(self):
        msg = "HTTPSConnectionPool: Max retries exceeded with url: /bot555123:HW_SECRET_TOKEN/sendMessage"
        scrubbed = app.redact_secrets(msg)
        self.assertNotIn("555123:HW_SECRET_TOKEN", scrubbed)
        self.assertIn("/bot<REDACTED>/sendMessage", scrubbed)

    def test_traceback_in_the_log_hides_the_token(self):
        try:
            raise OSError("https://api.telegram.org/bot123456:SECRET/sendMessage")
        except OSError:
            record = logging.LogRecord("bot", logging.ERROR, __file__, 1, "Job failed", (), sys.exc_info())
        app.SecretRedactionFilter().filter(record)
        line = logging.Formatter().format(record)
        self.assertIn("Traceback", line)
        self.assertNotIn("SECRET", line)

    def test_redaction_leaves_ordinary_addresses_alone(self):
        url = "https://example.com/bottleneck/bots?page=2"
        self.assertEqual(app.redact_secrets(url), url)

    def test_failing_first_run_does_not_stop_the_bot(self):
        with patch.object(app, "run_pipeline", side_effect=RuntimeError("boom")), patch.object(
            app, "send_telegram"
        ), patch.object(app, "BackgroundScheduler") as scheduler, patch.object(
            app.time, "sleep", side_effect=KeyboardInterrupt
        ), self.assertLogs(app.log, "ERROR"):
            app.main()
        scheduler.return_value.start.assert_called_once()

    def test_escape_html_attr_preserves_query_entities_and_quotes(self):
        raw_url = 'https://example.com/fab?a=1&region=tw&section=hbm&copy=1&q="cowos"'
        escaped = app.escape_html_attr(raw_url)
        self.assertIn("&amp;region=tw", escaped)
        self.assertIn("&amp;section=hbm", escaped)
        self.assertIn("&amp;copy=1", escaped)
        self.assertIn("&quot;cowos&quot;", escaped)
        self.assertNotIn("®", escaped)
        self.assertNotIn("§", escaped)
        self.assertNotIn("©", escaped)

    def test_clean_text_strips_html_without_eating_math(self):
        raw = "<div>CoWoS pitch < 10um &amp; thermal > 2000 W/m*K</div>"
        self.assertEqual(app.clean_text(raw), "CoWoS pitch < 10um & thermal > 2000 W/m*K")

    def test_clean_text_removes_only_real_tags(self):
        for text in ("for n<N the link runs at >1 TB/s", "std::vector<int> beats List<String>", "a <b and c> d"):
            self.assertEqual(app.clean_text(text), text)
        markup = '<p class="lead">A &lt;b&gt;bold&lt;/b&gt; claim<br/> with a <a href="https://example.com/?a=1">link</a></p>'
        self.assertEqual(app.clean_text(markup), "A bold claim with a link")
        self.assertEqual(app.clean_text("half an emoji \ud83d here"), "half an emoji here")

    def test_llm_outage_preserves_queue_and_reloads_from_sqlite(self):
        items = [
            {
                "title": f"HBM4 Milestone {i}",
                "url": f"https://example.com/hw-{i}",
                "source": "Test",
                "source_type": "rss",
                "raw_summary": "Detailed 2048-bit interface bandwidth specs " * 10,
                "_enqueued_at": app.utc_now().isoformat(),
            }
            for i in range(4)
        ]
        app.CANDIDATE_QUEUE.extend(items)
        app.db_enqueue_pending(items)

        with patch.object(app, "classify_batch", return_value=None), patch.object(
            app, "send_telegram", return_value=True
        ) as mock_tg:
            app.drain_queue()

        self.assertEqual(len(app.CANDIDATE_QUEUE), 4)
        self.assertTrue(all(it.get("_retry_count", 0) == 0 for it in app.CANDIDATE_QUEUE))
        mock_tg.assert_called_once()

        app.CANDIDATE_QUEUE.clear()
        app.SEEN_URLS_CACHE.clear()
        app.SEEN_FINGERPRINTS_CACHE.clear()
        self.assertEqual(app.load_pending_queue(), 4)

    def _judge(self, titles, answer):
        """Flush until nothing is left. answer(batch) stands in for the LLM. Returns status -> number of stories."""
        items = [
            {"title": title, "url": f"https://example.com/judge-{n}", "raw_summary": "Measured figures. " * 10}
            for n, title in enumerate(titles)
        ]
        app.db_enqueue_pending(items)
        app.CANDIDATE_QUEUE.extend(items)
        with patch.object(app, "classify_batch", side_effect=answer), patch.object(app.time, "sleep"), patch.object(
            app, "send_telegram", return_value=True
        ) as self.telegram:
            app.drain_queue()
            app.drain_queue()  # one call stops after a few flushes
        return dict(app.connect_db().execute("SELECT status, count(*) FROM processed_urls GROUP BY status").fetchall())

    def test_story_the_llm_declines_does_not_hold_up_the_others(self):
        def answer(batch):
            if any(item["title"] == "declined" for item in batch):
                return app._REFUSED
            return [{"index": n, "relevant": True, "score": 7.2} for n in range(len(batch))]

        titles = [f"Story number {n}" for n in range(11)]
        self.assertEqual(self._judge([*titles[:3], "declined", *titles[3:]], answer), {"accepted": 11, "failed_permanent": 1})
        self.telegram.assert_not_called()

    def test_story_that_breaks_the_answer_does_not_hold_up_the_others(self):
        def answer(batch):
            if any(item["title"] == "breaks the answer" for item in batch):
                return None
            return [{"index": n, "relevant": True, "score": 7.2} for n in range(len(batch))]

        titles = [f"Story number {n}" for n in range(11)]
        self.assertEqual(self._judge([*titles[:3], "breaks the answer", *titles[3:]], answer), {"accepted": 11})

    def test_story_with_an_invalid_score_is_asked_again(self):
        scores = iter([85, "8/10", 7.2])
        self.assertEqual(
            self._judge(["Story"], lambda batch: [{"index": 0, "relevant": True, "score": next(scores)}]), {"accepted": 1}
        )

    def test_one_outage_and_one_recovery_message_per_hour(self):
        with patch.object(app, "send_telegram", return_value=True) as telegram:
            for _ in range(5):
                app._notify_llm_outage_if_due(3)
                app._notify_llm_recovery_if_needed()
        self.assertEqual(telegram.call_count, 2)

    def test_outage_and_recovery_messages_are_repeated_until_telegram_takes_them(self):
        with patch.object(app, "send_telegram", side_effect=[False, True, False, True]) as telegram:
            for _ in range(3):
                app._notify_llm_outage_if_due(3)
            for _ in range(3):
                app._notify_llm_recovery_if_needed()
        self.assertEqual(telegram.call_count, 4)

    def test_declined_content_is_told_apart_from_an_outage(self):
        answer = {"candidates": [{"finishReason": "PROHIBITED_CONTENT"}]}
        self.assertTrue(app._is_refusal(*app._extract_llm_text("gemini", answer)[1]))
        answer = {"choices": [{"finish_reason": "content_filter", "message": {"content": ""}}]}
        self.assertTrue(app._is_refusal(*app._extract_llm_text("openrouter", answer)[1]))
        self.assertTrue(app._is_refusal(400, "Content Exists Risk"))
        self.assertTrue(app._is_refusal(403, "Your input was flagged"))
        self.assertFalse(app._is_refusal(400, "API key not valid"))
        self.assertFalse(app._is_refusal(503, "The model is overloaded"))

    def test_rate_limit_does_not_split_the_batches(self):
        for status, embedded in ((429, False), (503, False), (200, True)):
            sizes, busy = [], iter([False, True, True, False, True, False])

            def post(url, json=None, **_):
                sizes.append(len(app.json.loads(json["messages"][1]["content"])["items"]))
                answer = {"results": [{"index": n, "relevant": False, "score": 2} for n in range(sizes[-1])]}
                body = {"choices": [{"message": {"content": app.json.dumps(answer)}}]}
                if next(busy):
                    body = {"error": {"code": 429, "message": "rate limit"}}
                    return MagicMock(status_code=status, text="rate limit", json=lambda: body)
                return MagicMock(status_code=200, text="ok", json=lambda: body)

            size = app.LLM_BATCH_SIZE
            items = [{"title": f"Story {status} {embedded} {n}", "url": f"https://example.com/{status}{embedded}{n}"} for n in range(3 * size)]
            with patch.object(app.requests, "post", side_effect=post), patch.object(app.time, "sleep"), patch.object(
                app, "_get_llm_execution_plan", return_value=[("openrouter", "a-model")]
            ), patch.object(app, "LLM_MODEL_MAX_RETRIES", 1):
                result = app.classify_and_insert(items)
            self.assertEqual(sizes, [size] * 6)
            self.assertEqual((result["processed"], result["failed_items"], result["suspect_items"]), (3 * size, [], []))

    def test_alert_overflow_stays_pending_and_digest_isolates_poison_item(self):
        orig_max = app.MAX_ALERTS_PER_FLUSH
        app.MAX_ALERTS_PER_FLUSH = 2
        try:
            for idx in range(3):
                app.insert_item(
                    {
                        "title": f"Alert Signal {idx}",
                        "url": f"https://example.com/a-{idx}",
                        "source": "Test",
                        "source_type": "rss",
                        "category": "Packaging",
                        "hardware_domain": "packaging",
                        "bottleneck_addressed": "interconnect",
                        "specific_tech": "CoWoS-L",
                        "relevance_score": 9.0,
                        "why_it_matters": "Detail",
                        "ai_revolution_thesis": "Thesis",
                        "telegram_summary": "Summary",
                        "raw_summary": "Raw",
                        "raw_llm_json": "{}",
                    }
                )
            with patch.object(app, "send_telegram", return_value=(True, False)):
                self.assertEqual(app.flush_pending_alerts(), 2)
                self.assertEqual(app.send_digest(), 0)
                self.assertEqual(app.flush_pending_alerts(), 1)
        finally:
            app.MAX_ALERTS_PER_FLUSH = orig_max

    def test_account_errors_leave_alerts_and_digest_pending(self):
        for n, score in enumerate((9.0, 7.2)):
            app.insert_item({"title": f"Story {n}", "url": f"https://example.com/t-{n}", "relevance_score": score})
        answers = ((401, "Unauthorized"), (403, "Forbidden: bot was kicked"), (400, "Bad Request: chat not found"))
        for code, text in answers:
            with self.subTest(text), patch.multiple(
                app, TELEGRAM_BOT_TOKEN="1:test", TELEGRAM_CHAT_ID="1"
            ), patch.object(app.time, "sleep"), patch.object(
                app.requests, "post", return_value=MagicMock(status_code=code, text=text)
            ) as post:
                app.flush_pending_alerts()
                app.send_digest()
                self.assertTrue(post.called)
                rows = app.connect_db().execute("SELECT sent_alert, digest_sent FROM items").fetchall()
                self.assertEqual([tuple(row) for row in rows], [(0, 0), (0, 0)])

    def test_refused_alert_is_skipped_only_if_telegram_takes_others(self):
        def send(message, **kwargs):
            return (False, True) if "Refused" in message else (True, False)

        def status(title):
            return app.connect_db().execute("SELECT sent_alert FROM items WHERE title = ?", (title,)).fetchone()[0]

        alert = {"relevance_score": 9.0}
        app.insert_item({**alert, "title": "Refused", "url": "https://example.com/refused"})
        with patch.object(app, "send_telegram", side_effect=send):
            app.flush_pending_alerts()
            self.assertEqual(status("Refused"), 0)
            app.insert_item({**alert, "title": "Accepted", "url": "https://example.com/accepted"})
            app.flush_pending_alerts()
        self.assertEqual((status("Refused"), status("Accepted")), (-1, 1))

    def test_arxiv_max_results_capped_at_2000_and_throttled(self):
        captured_urls = []

        def fake_arxiv_atom(url, **kwargs):
            captured_urls.append(url)
            return []

        orig_per_cat = app.ARXIV_RESULTS_PER_CATEGORY
        app.ARXIV_RESULTS_PER_CATEGORY = 20
        try:
            with patch.object(app, "_fetch_arxiv_atom", side_effect=fake_arxiv_atom):
                app.fetch_arxiv()
                app.fetch_arxiv()
        finally:
            app.ARXIV_RESULTS_PER_CATEGORY = orig_per_cat

        self.assertEqual(len(captured_urls), 1)
        max_res = int(parse_qs(urlsplit(captured_urls[0]).query)["max_results"][0])
        self.assertLessEqual(max_res, 2000)

    def test_slow_source_is_collected_by_the_next_round(self):
        release = threading.Event()
        starts = []

        def slow_source():
            starts.append(1)
            if len(starts) > 1:
                return []
            release.wait(10)
            return [{"title": "Late story", "url": "https://example.com/late"}]

        quiet = ("arxiv", "techmeme", "specialist_rss", "supply_chain_rss", "universal_html_scrapers", "sec_edgar")
        with patch.multiple(
            app,
            FETCH_SOURCE_TIMEOUT_SECONDS=0.1,
            fetch_hackernews=slow_source,
            **{f"fetch_{name}": list for name in quiet},
        ):
            self.assertEqual(app.fetch_all_sources(), [])
            self.assertEqual(app.fetch_all_sources(), [])
            self.assertEqual(len(starts), 1, "a source that is still running must not start twice")
            release.set()
            app._running_fetches["hackernews"].result(timeout=5)
            self.assertEqual([item["title"] for item in app.fetch_all_sources()], ["Late story"])

    def test_failed_arxiv_poll_is_repeated_next_round(self):
        with patch.object(app, "safe_http_get", side_effect=OSError("down")) as get, patch.object(app.time, "sleep"):
            app.fetch_arxiv()
            requests_per_round = get.call_count
            app.fetch_arxiv()
        self.assertEqual(get.call_count, 2 * requests_per_round)

    def test_refused_github_token_falls_back_to_the_public_feed(self):
        feed = (
            b"<rss version='2.0'><channel><item><title>v1.2 released</title>"
            b"<link>https://github.com/o/r/releases/tag/v1.2</link></item></channel></rss>"
        )
        tokens = []

        def get(url, headers, **kwargs):
            tokens.append(headers.get("Authorization"))
            return MagicMock(status_code=401 if tokens[-1] else 200, headers={}, content=feed)

        with patch.object(app, "GITHUB_TOKEN", "expired"), patch.object(
            app, "fetch_rss_with_tls_fallback", side_effect=get
        ):
            items = app.fetch_standard_rss("https://github.com/o/r/releases.atom", max_items=5)
        self.assertEqual(tokens, ["Bearer expired", None])
        self.assertEqual(len(items), 1)

    def test_score_bounds_and_snippet_binary_guard(self):
        self.assertEqual(app.parse_valid_score(7.5), 7.5)
        self.assertIsNone(app.parse_valid_score(85))
        self.assertIsNone(app.parse_valid_score(-0.5))

        resp = MagicMock()
        resp.status_code = 200
        resp.headers = {"Content-Type": "application/pdf", "Content-Length": "314572800"}
        resp.__enter__.return_value = resp
        resp.__exit__.return_value = False
        session = MagicMock()
        session.get.return_value = resp

        self.assertEqual(app.fetch_webpage_summary_snippet(session, "https://example.com/big.pdf"), "")
        resp.iter_content.assert_not_called()
        self.assertEqual(resp.raw.mock_calls, [], "the body must stay unread")

    def _read_feed(self, *versions):
        """How many stories each round reads, with one version of the feed per round. A version is a list of
        (number, age in days). Like a real server, this one answers 304 as long as the feed is the same."""
        counts = []
        for version in versions:
            etag = f'"{hash(tuple(version))}"'
            entries = "".join(
                f"<item><title>Post {n}</title><link>https://example.com/post-{n}</link>"
                f"<pubDate>{app.utc_now() - dt.timedelta(days=age):%a, %d %b %Y %H:%M:%S GMT}</pubDate></item>"
                for n, age in version
            )
            body = f"<rss version='2.0'><channel>{entries}</channel></rss>".encode()

            def get(url, headers, **kwargs):
                if headers.get("If-None-Match") == etag:
                    return MagicMock(status_code=304, headers={})
                return MagicMock(status_code=200, headers={"ETag": etag}, content=body)

            with patch.object(app, "fetch_rss_with_tls_fallback", side_effect=get):
                items = app.fetch_standard_rss("https://example.com/feed", max_items=12)
            for item in items:
                app.mark_url_processed(item, "rejected")
            counts.append(len(items))
        return counts

    def test_busy_feed_is_read_over_several_rounds(self):
        posts = [(n, 0) for n in range(30)]
        self.assertEqual(self._read_feed(posts, posts, posts, posts), [12, 12, 6, 0])

    def test_old_posts_further_down_are_not_news(self):
        posts = [(n, 1) for n in range(12)] + [(n, 200) for n in range(12, 50)]
        self.assertEqual(self._read_feed(posts, [(99, 0)] + posts), [12, 1])

    def test_error_page_with_etag_does_not_count_as_a_healthy_feed(self):
        url = "https://example.com/blocked-feed"
        page = MagicMock(status_code=200, headers={"ETag": '"x"'}, content=b"<html><title>Just a moment...</title></html>")
        with patch.object(app, "fetch_rss_with_tls_fallback", return_value=page), patch.object(
            app, "safe_http_get", side_effect=OSError("no archived copy")
        ):
            result = app.fetch_standard_rss(url, return_result=True)
        self.assertEqual(result.status, app.RSSFetchStatus.ERROR)
        self.assertFalse(app._get_feed_cache_headers(url), "the next round would get a 304 and call the feed healthy")

    def test_feed_that_mentions_a_block_page_is_still_a_feed(self):
        feed = (
            b"<rss version='2.0'><channel><item><title>Just a moment... how bot checks work</title>"
            b"<link>https://example.com/bot-checks</link></item></channel></rss>"
        )
        answer = MagicMock(status_code=200, headers={}, content=feed)
        with patch.object(app, "fetch_rss_with_tls_fallback", return_value=answer):
            self.assertEqual(len(app.fetch_standard_rss("https://example.com/feed-2")), 1)

    def test_headline_only_story_counts_as_new_once_its_text_is_there(self):
        url = "https://example.com/short-then-long"
        app.mark_url_processed({"title": "Story", "url": url, "raw_summary": ""}, "rejected_stub")
        self.assertTrue(app.is_url_known(url, item={"title": "Story", "raw_summary": ""}))
        self.assertFalse(app.is_url_known(url, item={"title": "Story", "raw_summary": "Measured figures. " * 20}))

    def test_fingerprint_ttl_and_stub_upgrade(self):
        stub = {
            "title": "Weekly Semiconductor Supply Roundup",
            "url": "https://example.com/semi-1",
            "source": "HN",
            "source_type": "community",
            "raw_summary": "Newest Hacker News story. Points: 1. Comments: 0. Text: ",
        }
        app.mark_url_processed(stub, "rejected_stub")
        fp = app.item_fingerprint(stub)
        rich = dict(stub, raw_summary="Detailed TSMC N2 backside power delivery yield measurements " * 5)
        self.assertFalse(app.processed_url_exists(rich["url"], item=rich))
        self.assertFalse(app.processed_fingerprint_exists(fp, item=rich))

        old_ts = (app.utc_now() - dt.timedelta(days=app.FINGERPRINT_TTL_DAYS + 2)).isoformat()
        conn = app.connect_db()
        conn.execute(
            "UPDATE processed_fingerprints SET status = 'rejected', last_seen_at = ? WHERE content_fingerprint = ?",
            (old_ts, fp),
        )
        conn.commit()
        self.assertFalse(app.processed_fingerprint_exists(fp, item=stub))

    @staticmethod
    def _found(n, **changes):
        return {
            "title": f"Interconnect result number {n}",
            "url": f"https://example.com/story-{n}",
            "source": "Test",
            "source_type": "rss",
            "raw_summary": f"Measured bandwidth and power of design {n}. " * 5,
            **changes,
        }

    def _accepted_titles(self, found):
        """One fetch and the flushes after it, with an LLM that accepts everything."""

        def accept(batch):
            return [{"index": n, "relevant": True, "score": 7.2} for n in range(len(batch))]

        with patch.object(app, "fetch_all_sources", return_value=found), patch.object(
            app, "classify_batch", side_effect=accept
        ), patch.object(app.time, "sleep"), patch.object(app, "send_telegram", return_value=True):
            app.run_pipeline()
        return [row["title"] for row in app.connect_db().execute("SELECT title FROM items ORDER BY id")]

    def test_stories_beyond_the_queue_limit_wait_in_sqlite(self):
        with patch.object(app, "CANDIDATE_QUEUE_MAX", 3):
            self.assertEqual(len(self._accepted_titles([self._found(n) for n in range(5)])), 5)
        waiting = app.connect_db().execute("SELECT count(*) FROM pending_queue").fetchone()[0]
        self.assertEqual(waiting, 0)

    def test_one_broken_character_costs_no_story(self):
        found = [self._found(0), self._found(1, title="Half an emoji \ud83d in the title"), self._found(2)]
        self.assertEqual(len(self._accepted_titles(found)), 3)

    def test_headline_only_copy_is_not_reported_twice(self):
        full = self._found(1)
        headline = self._found(1, url="https://example.com/forum-1", raw_summary="")
        self.assertEqual(self._accepted_titles([headline, full]), [full["title"]])
        self.assertFalse(app.insert_item({**headline, "relevance_score": 9.0}), "the same title is stored already")


if __name__ == "__main__":
    unittest.main()
