import io
import logging
import unittest
from datetime import date
from unittest.mock import MagicMock, Mock, patch

import campusgroups_food_digest as d

DAY = date(2026, 11, 30)


class EventTimeoutTests(unittest.TestCase):
    def setUp(self):
        self.config = d.RuntimeConfig(netid="test", password="test")
        self.events = [d.PublicEvent(
            event_id=i, title=f"Event {i}", organizer_name="Club",
            start_date=DAY, end_date=DAY, time_text="Noon",
            event_url=f"https://kellogg.campusgroups.com/rsvp_boot?id={i}",
        ) for i in (1, 2)]
        self.food = d.FoodEvent(title="Verified lunch", organizer_name="Club",
                               event_url=self.events[0].event_url,
                               food_detection_source="food_provided", room_text="KGH 1420")

    def collect(self, second_error=None, first_food=True, session_valid=True):
        def build(event, *_):
            if event.event_id == 1:
                return self.food if first_food else None
            raise second_error or d.EventRenderTimeout("unreadable")
        with patch.object(d, "fetch_list_payload"), \
             patch.object(d, "parse_list_entries", return_value=[]), \
             patch.object(d, "select_events_for_date", return_value=self.events), \
             patch.object(d, "build_food_event", side_effect=build), \
             patch.object(d, "validate_session", return_value=session_valid) as validate:
            result = d.collect_food_events(self.config, DAY)
            validate.assert_called_once_with(self.config)
            return result

    def test_isolated_timeout_keeps_verified_food_and_warns_in_slack(self):
        result = self.collect()
        self.assertEqual(result.food_events, [self.food])
        self.assertEqual(result.unverified_events, [self.events[1]])
        payload = d.build_slack_payload(result, True).model_dump(mode="json")
        for text in ("Verified lunch", "Coverage incomplete", "Event 2", "unreadable"):
            self.assertIn(text, payload["text"])
        self.assertIn("Coverage incomplete", str(payload["blocks"]))

    def test_verified_no_food_plus_timeout_never_claims_complete_coverage(self):
        result = self.collect(first_food=False)
        text = d.build_slack_text(result, True)
        self.assertIn("No verified lunch", text)
        self.assertIn("Coverage incomplete", text)

    def test_partial_digest_keeps_guarded_reserve_post_confirm_order(self):
        result = self.collect()
        guard = Mock()
        guard.delivered.return_value = False
        guard.reserve.return_value = True
        config = self.config.model_copy(update={"slack_webhook_url": "https://example.invalid/webhook"})
        trace = Mock()
        trace.attach_mock(guard.reserve, "reserve")
        trace.attach_mock(guard.confirm, "confirm")
        with patch.object(d.DeliveryGuard, "from_environment", return_value=guard), \
             patch.object(d, "load_runtime_config", return_value=config), \
             patch.object(d, "create_authenticated_runtime_config", return_value=config), \
             patch.object(d, "validate_session", return_value=True), \
             patch.object(d, "collect_food_events", return_value=result), \
             patch.object(d, "publish_event_snapshot"), \
             patch.object(d, "post_json") as post:
            trace.attach_mock(post, "post")
            self.assertEqual(d.main(["--date", DAY.isoformat(), "--send-slack", "--github-delivery-guard"]), 0)
        self.assertEqual([call[0] for call in trace.mock_calls], ["reserve", "post", "confirm"])
        self.assertIn("Coverage incomplete", post.call_args.args[1]["text"])
        self.assertIn("Verified lunch", post.call_args.args[1]["text"])

    def test_mid_collection_auth_expiry_stops_delivery(self):
        with self.assertRaises(d.SessionValidationError):
            self.collect(session_valid=False)
        with self.assertRaises(d.SessionValidationError):
            self.collect(second_error=d.SessionValidationError("login redirect"))

    def test_unexpected_internal_errors_still_fail_closed(self):
        for error in (RuntimeError("bad parser"), d.PlaywrightTimeoutError("unclassified")):
            with self.subTest(error=error), self.assertRaises(type(error)):
                self.collect(second_error=error)

    def test_all_timed_out_events_fail_without_sending_or_receipt(self):
        guard = Mock()
        guard.delivered.return_value = False
        with patch.object(d.DeliveryGuard, "from_environment", return_value=guard), \
             patch.object(d, "load_runtime_config", return_value=self.config), \
             patch.object(d, "create_authenticated_runtime_config", return_value=self.config), \
             patch.object(d, "validate_session", return_value=True), \
             patch.object(d, "fetch_list_payload"), \
             patch.object(d, "parse_list_entries", return_value=[]), \
             patch.object(d, "select_events_for_date", return_value=self.events), \
             patch.object(d, "build_food_event", side_effect=d.EventRenderTimeout("unreadable")), \
             patch.object(d, "post_json") as post:
            self.assertEqual(d.main(["--date", DAY.isoformat(), "--send-slack", "--github-delivery-guard"]), 1)
        post.assert_not_called()
        guard.reserve.assert_not_called()
        guard.confirm.assert_not_called()

    def render_timeout(self, destination):
        playwright = MagicMock()
        browser = playwright.chromium.launch.return_value
        page = browser.new_context.return_value.new_page.return_value
        page.url = destination
        page.locator.return_value.wait_for.side_effect = d.PlaywrightTimeoutError("sensitive-message")
        manager = MagicMock()
        manager.__enter__.return_value = playwright
        with patch.object(d, "sync_playwright", return_value=manager):
            d.fetch_rendered_event_detail_once(self.events[0].event_url, self.config)

    def test_browser_login_timeout_is_auth_failure_not_partial_coverage(self):
        with self.assertRaises(d.SessionValidationError) as caught:
            self.render_timeout(d.DEFAULT_BASE_URL + "/webapp/auth/login?token=secret")
        self.assertNotIn("secret", str(caught.exception))

    def test_timeout_diagnostics_omit_url_query_and_browser_error(self):
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        handler.setFormatter(d.StructuredLogFormatter())
        d.LOGGER.addHandler(handler)
        self.addCleanup(d.LOGGER.removeHandler, handler)
        with self.assertRaises(d.PlaywrightTimeoutError):
            self.render_timeout(d.DEFAULT_BASE_URL + "/w/event?token=secret")
        output = stream.getvalue()
        self.assertIn('render_stage="title"', output)
        self.assertNotIn("secret", output)
        self.assertNotIn("sensitive-message", output)


if __name__ == "__main__":
    unittest.main()
