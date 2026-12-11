from importlib.metadata import version as _package_version
project = "oceanliner"
author = "Aniruddh Radhakrishnan"
copyright = "2026, Aniruddh Radhakrishnan"
release = _package_version("oceanliner")
extensions = [
    "myst_parser",
    "sphinx.ext.autodoc",
    "sphinx.ext.viewcode",
    "sphinx_design",
    "sphinx_copybutton",
]
myst_enable_extensions = ["colon_fence", "deflist"]
myst_heading_anchors = 3
html_theme = "furo"
html_title = f"oceanliner {release}"
html_theme_options = {
    "source_repository": "https://github.com/loggerheads-with-binary/oceanliner/",
    "source_branch": "main",
    "source_directory": "docs/",
    "navigation_with_keys": True,
    "light_css_variables": {"color-brand-primary": "#0b6e99", "color-brand-content": "#0b6e99"},
    "dark_css_variables": {"color-brand-primary": "#5bb8e0", "color-brand-content": "#5bb8e0"},
}
toc_object_entries = False  # keep the right-hand outline to section headings
html_static_path = ["_static"]
html_css_files = ["custom.css"]
autodoc_member_order = "bysource"
autodoc_typehints = "none"  # the extension's signatures come from its own docstrings
