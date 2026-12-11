from importlib.metadata import version as _package_version

project = "oceanliner"
author = "Aniruddh Radhakrishnan"
copyright = "2026, Aniruddh Radhakrishnan"
release = _package_version("oceanliner")

extensions = ["myst_parser", "sphinx.ext.autodoc", "sphinx.ext.viewcode"]
html_theme = "furo"
html_title = f"oceanliner {release}"

# README.md is the guide; its in-page links need heading anchors.
myst_heading_anchors = 3
autodoc_member_order = "bysource"
autodoc_typehints = "none"  # the extension's signatures come from its own docstrings
