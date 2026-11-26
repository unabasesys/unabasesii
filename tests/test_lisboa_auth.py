import unittest
from unittest.mock import Mock, patch

from app.services import compras_pdf_scheduler as scheduler


class LisboaAuthTests(unittest.TestCase):
    def test_sends_key_in_header_and_returns_companies(self):
        companies = [{"empresa": "prueba.unabase.com"}]
        response = Mock(status_code=200)
        response.json.return_value = {"data": companies}
        with patch.object(scheduler, "ROMA_API_KEY", "test-key"), patch.object(
            scheduler.requests, "get", return_value=response
        ) as get:
            self.assertEqual(scheduler._fetch_empresas(), companies)
        get.assert_called_once_with(
            scheduler.LISBOA_API_URL, headers={"x-api-key": "test-key"},
            timeout=30, allow_redirects=False,
        )
        response.raise_for_status.assert_called_once()

    def test_missing_key_does_not_send_empty_credential(self):
        response = Mock(status_code=200)
        response.json.return_value = {"data": []}
        with patch.object(scheduler, "ROMA_API_KEY", ""), patch.object(
            scheduler.requests, "get", return_value=response
        ) as get:
            self.assertEqual(scheduler._fetch_empresas(), [])
        self.assertEqual(get.call_args.kwargs["headers"], {})

    def test_redirect_is_not_followed_or_parsed(self):
        response = Mock(status_code=302)
        with patch.object(scheduler, "ROMA_API_KEY", "test-key"), patch.object(
            scheduler.requests, "get", return_value=response
        ) as get, self.assertLogs(scheduler.logger, level="ERROR") as logs:
            self.assertEqual(scheduler._fetch_empresas(), [])
        self.assertFalse(get.call_args.kwargs["allow_redirects"])
        response.json.assert_not_called()
        self.assertNotIn("test-key", " ".join(logs.output))


if __name__ == "__main__":
    unittest.main()
