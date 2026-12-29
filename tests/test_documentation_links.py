"""Keep source status tied to current pins and local documentation self-contained."""

import json
import re
import tomllib
from pathlib import Path
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
ADAPTER = ROOT / "homekit-adapter"
STATUS = "direct-homekit-status.md#current-source-and-verification"


def _headings(path):
    names = re.findall(r"^#{1,6} (.+)$", path.read_text(), flags=re.MULTILINE)
    return {re.sub(r"[^\w\s-]", "", title.lower().strip()).replace(" ", "-") for title in names}


def test_local_documentation_links_resolve_inside_a_single_checkout():
    files = [
        ROOT / "README.md",
        ADAPTER / "README.md",
        ADAPTER / "vendor/README.md",
        *DOCS.rglob("*.md"),
    ]
    for path in files:
        source = path.read_text()
        destinations = re.findall(r"\]\(([^)]+)\)", source)
        destinations += re.findall(r'<(?:a|img|source)\b[^>]*\b(?:href|src)="([^"]+)"', source)
        for link in destinations:
            target = urlsplit(link)
            if target.scheme:
                continue
            relative = unquote(target.path)
            resolved = (path.parent / relative).resolve() if relative else path
            label = f"{path.relative_to(ROOT)} → {link}"
            assert not Path(relative).is_absolute() and resolved.is_relative_to(ROOT), label
            assert resolved.exists(), label
            if target.fragment and resolved.suffix == ".md":
                assert unquote(target.fragment) in _headings(resolved), label


def test_guide_and_acceptance_use_the_current_source_status_and_label_history():
    guide = (DOCS / "server-guide.md").read_text()
    acceptance = (DOCS / "noncamera-acceptance.md").read_text()
    assert f"]({STATUS})" in guide and f"]({STATUS})" in acceptance
    current, historical = (
        (DOCS / "direct-homekit-status.md")
        .read_text()
        .split("## Historical implementation records")
    )
    lock = json.loads((ADAPTER / "package-lock.json").read_text())
    expected = lock["packages"]["node_modules/@homebridge/hap-nodejs"]["version"]
    assert set(re.findall(r"\d+\.\d+\.\d+-halo\.\d+", current)) == {expected}
    assert "python tools/build_hap_dependency.py --fetch --verify" in current
    assert "Hardware acceptance remains pending" in current
    assert "2.3.0-halo.1" in historical
    assert acceptance.index("Historical candidate") < acceptance.index("2.3.0-halo.1")
    requirements = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["dependencies"]
    for name in ("ring-doorbell", "aiortc", "av"):
        selected = next(item for item in requirements if item.startswith(name + "=="))
        assert f"`{selected}`" in current


def test_gtk_design_paths_are_attributed_to_the_external_repository():
    design = (DOCS / "engineering/web-interface-plan-2026-11-13.md").read_text()
    assert "https://github.com/JamesFromFL/halo-gtk" in design
    assert "../halo-gtk/" not in design
    for path in (
        "src/halo_gtk/window.py",
        "src/halo_gtk/ui_style.py",
        "src/halo_gtk/settings_page.py",
        "src/halo_gtk/settings_window.py",
        "doc/images/halo-dashboard.webp",
        "doc/images/halo-settings.webp",
    ):
        assert f"`{path}`" in design
