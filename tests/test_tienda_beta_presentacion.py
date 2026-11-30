import re
import unittest
from pathlib import Path

import app as app_module


class TiendaBetaPresentacionTests(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()

    def _login_as_admin(self):
        with self.client.session_transaction() as sess:
            sess[app_module._ADMIN_SESSION_KEY] = True

    def test_beta_is_protected_and_returns_to_preview_after_login(self):
        response = self.client.get("/tienda-beta")

        self.assertEqual(response.status_code, 302)
        self.assertIn("/admin/login?next=/tienda-beta", response.headers["Location"])

    def test_beta_uses_live_store_template_and_keeps_production_route_separate(self):
        self._login_as_admin()
        beta = self.client.get(
            "/tienda-beta",
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/130"},
        )
        production = self.client.get("/tienda")

        self.assertEqual(beta.status_code, 200)
        beta_html = beta.get_data(as_text=True)
        beta_body = re.search(r"<body[^>]*\bclass=\"([^\"]*)\"", beta_html)
        self.assertIn("tienda-beta-editorial", beta_body.group(1) if beta_body else "")
        self.assertIn("css/tienda-beta/tienda-beta.css", beta_html)
        self.assertNotIn("fonts.googleapis.com", beta_html)
        self.assertIn('class="beta-halftone-band"', beta_html)
        self.assertIn('href="/tienda-beta?agenda=1">Agendar una torta</a>', beta_html)
        self.assertIn("/api/tienda/productos?ts=", beta_html)

        self.assertEqual(production.status_code, 200)
        production_html = production.get_data(as_text=True)
        self.assertNotIn('class="tienda-beta-editorial"', production_html)
        self.assertNotIn("css/tienda-beta/tienda-beta.css", production_html)
        self.assertNotIn("fonts.googleapis.com", production_html)

        beta_css = Path("static/css/tienda-beta/tienda-beta.css").read_text(encoding="utf-8")
        beta_tokens = Path("static/css/tienda-beta/tokens.css").read_text(encoding="utf-8")
        self.assertIn("body.tienda-beta-editorial:not(.tienda-preview-agenda) .layout", beta_css)
        self.assertIn("grid-template-columns: repeat(3, minmax(0, 1fr))", beta_css)
        self.assertIn("--font-display: var(--store-serif", beta_tokens)
        self.assertIn('--font-body: "Segoe UI", Tahoma, sans-serif', beta_tokens)

    def test_beta_mobile_keeps_the_responsive_store_classes(self):
        self._login_as_admin()
        response = self.client.get(
            "/tienda-beta",
            headers={"User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X)"},
        )

        self.assertEqual(response.status_code, 200)
        html = response.get_data(as_text=True)
        body = re.search(r"<body[^>]*\bclass=\"([^\"]*)\"", html)
        self.assertIn("mobile-ui", body.group(1) if body else "")
        self.assertIn("tienda-beta-editorial", body.group(1) if body else "")
        self.assertIn('class="beta-halftone-band"', html)

    def test_beta_agenda_link_reuses_existing_agenda_mode(self):
        self._login_as_admin()
        response = self.client.get("/tienda-beta?agenda=1")

        self.assertEqual(response.status_code, 200)
        html = response.get_data(as_text=True)
        body = re.search(r"<body[^>]*\bclass=\"([^\"]*)\"", html)
        self.assertIn("tienda-preview-agenda", body.group(1) if body else "")
        self.assertIn('const _forceAgendaFromServer = true;', html)
        self.assertIn('href="/tienda-beta?agenda=1">Agendar una torta</a>', html)


if __name__ == "__main__":
    unittest.main()
