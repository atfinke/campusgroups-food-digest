import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import campusgroups_food_digest as d


class TitleScopeTests(unittest.TestCase):
    def test_readiness_and_extraction_share_title_scope(self):
        manager = MagicMock()
        browser = manager.__enter__.return_value.chromium.launch.return_value
        page = browser.new_context.return_value.new_page.return_value
        page.url = d.DEFAULT_BASE_URL + "/w/event"
        page.evaluate.return_value = {
            "title": "Before we break: Who's Leading You?",
            "date_text": "Thu, Dec 03, 2026, 12:00 PM",
            "description": "Lunch will be served!",
        }
        with patch.object(d, "sync_playwright", return_value=manager):
            detail = d.fetch_rendered_event_detail_once(
                d.DEFAULT_BASE_URL + "/rsvp_boot?id=1",
                d.RuntimeConfig(netid="test", password="test"),
            )
        page.locator.assert_called_once_with(d.EVENT_TITLE_SELECTOR)
        self.assertEqual(page.evaluate.call_args.args[1], d.EVENT_TITLE_SELECTOR)
        self.assertIsNotNone(detail.description_food_match)

    def test_description_headings_do_not_create_strict_mode_violation(self):
        # Offline real Chromium fixture: reproduces the production duplicate h1.
        with d.sync_playwright() as p:
            if not Path(p.chromium.executable_path).exists():
                self.skipTest("Install Chromium with python -m playwright install chromium for DOM regression")
            browser = p.chromium.launch(headless=True)
            try:
                page = browser.new_page()
                page.set_content('''<h1>Before we break: Who's Leading You?</h1>
                    <h2>Event Details</h2><div data-slot="view-more-content">
                    <h1>Lunch will be served!</h1><div><h1>Another heading</h1></div></div>''')
                self.assertEqual(page.locator("h1").count(), 3)
                title = page.locator(d.EVENT_TITLE_SELECTOR)
                title.wait_for(timeout=1000)
                self.assertEqual(title.inner_text(), "Before we break: Who's Leading You?")
                page.set_content('<div data-slot="view-more-content"><h1>Lunch!</h1></div>')
                self.assertEqual(page.locator(d.EVENT_TITLE_SELECTOR).count(), 0)
            finally:
                browser.close()
