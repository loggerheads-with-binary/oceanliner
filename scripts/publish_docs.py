#!/usr/bin/env python3
"""Copy one Sphinx build into a versioned gh-pages site tree.

Layout after each run:
  /<version>/   one folder per release tag (for example /0.1.0/)
  /dev/         latest build from main
  /stable/      redirect to the highest release
  /versions.html  list of every published folder
  /index.html   redirect to /stable/, or /dev/ before the first release
"""
from __future__ import annotations

import argparse
import html
import re
import shutil
from pathlib import Path

SEMVER = re.compile(r"^\d+\.\d+\.\d+$")
PAGE = (
    '<!doctype html><meta charset="utf-8">'
    '<meta http-equiv="refresh" content="0; url={url}">'
    '<link rel="canonical" href="{url}"><title>oceanliner docs</title>'
    '<p>Redirecting to <a href="{url}">{url}</a>.</p>'
)


def _semver_key(name: str) -> tuple[int, ...]:
    return tuple(int(part) for part in name.split("."))


def _write_redirect(folder: Path, url: str) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "index.html").write_text(PAGE.format(url=url), encoding="utf-8")


def _write_versions_page(site: Path, releases: list[str], has_dev: bool) -> None:
    items = []
    if releases:
        items.append(f'<li><a href="stable/">stable</a> (&rarr; {releases[-1]})</li>')
    if has_dev:
        items.append('<li><a href="dev/">dev</a> (main branch)</li>')
    for name in reversed(releases):
        items.append(f'<li><a href="{html.escape(name)}/">{html.escape(name)}</a></li>')
    body = "\n".join(items) or "<li>nothing published yet</li>"
    (site / "versions.html").write_text(
        '<!doctype html><meta charset="utf-8"><title>oceanliner versions</title>'
        f"<h1>oceanliner documentation</h1><ul>\n{body}\n</ul>\n",
        encoding="utf-8",
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--site", required=True, type=Path, help="gh-pages checkout to update")
    parser.add_argument("--build", required=True, type=Path, help="Sphinx HTML output")
    parser.add_argument("--label", required=True, help="folder name: a release version or 'dev'")
    args = parser.parse_args()

    site: Path = args.site
    site.mkdir(parents=True, exist_ok=True)

    target = site / args.label
    if target.exists():
        shutil.rmtree(target)
    shutil.copytree(args.build, target)

    # Without this file GitHub Pages hides folders that start with an underscore (_static).
    (site / ".nojekyll").touch()

    releases = sorted(
        (d.name for d in site.iterdir() if d.is_dir() and SEMVER.match(d.name)),
        key=_semver_key,
    )
    has_dev = (site / "dev").is_dir()

    if releases:
        _write_redirect(site / "stable", f"../{releases[-1]}/")
    default = "stable/" if releases else "dev/"
    (site / "index.html").write_text(PAGE.format(url=default), encoding="utf-8")
    _write_versions_page(site, releases, has_dev)


if __name__ == "__main__":
    main()
