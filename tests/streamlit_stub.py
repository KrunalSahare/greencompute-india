"""A small stand-in for the `streamlit` module that EXECUTES page code against real data.

It answers widgets with their defaults, records what pages render, and raises StopExecution on st.stop().
It catches name errors, bad column names, wrong data shapes and crashes in OUR code. It cannot catch misuse of the
real Streamlit/Plotly APIs (arguments, layout, visual quality) - that needs `streamlit run app/Home.py` on your machine.
"""
from __future__ import annotations

import types
from types import SimpleNamespace


class StopExecution(Exception):
    pass


class _State(dict):
    __getattr__ = dict.get

    def __setattr__(self, k, v):
        self[k] = v


class _Ctx:
    """Context manager that also forwards st.* calls (st.columns()/tabs()/expander()/sidebar objects)."""

    def __init__(self, st):
        self._st = st

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def __getattr__(self, name):
        return getattr(self._st, name)


class StreamlitStub(types.ModuleType):
    def __init__(self):
        super().__init__("streamlit")
        self.session_state = _State()
        self.sidebar = _Ctx(self)
        self.calls: list[tuple[str, tuple]] = []
        self.nav_pages: list = []
        self.default_page = None

    # ---- bookkeeping --------------------------------------------------------------------------
    def _rec(self, name, *a):
        self.calls.append((name, a))

    def count(self, name: str) -> int:
        return sum(1 for n, _ in self.calls if n == name)

    def texts(self, name: str) -> list[str]:
        return [str(a[0]) for n, a in self.calls if n == name and a]

    # ---- layout ------------------------------------------------------------------------------
    def columns(self, spec, **kw):
        return [_Ctx(self) for _ in range(spec if isinstance(spec, int) else len(spec))]

    def tabs(self, labels):
        return [_Ctx(self) for _ in labels]

    def expander(self, *a, **k):
        return _Ctx(self)

    def spinner(self, *a, **k):
        return _Ctx(self)

    # ---- widgets (return defaults) ---------------------------------------------------------------
    def multiselect(self, label, options=(), default=None, **kw):
        self._rec("multiselect", label)
        return list(default) if default is not None else []

    def selectbox(self, label, options=(), index=0, **kw):
        self._rec("selectbox", label)
        opts = list(options)
        return opts[index] if opts else None

    def radio(self, label, options=(), index=0, **kw):
        self._rec("radio", label)
        return list(options)[index]

    def slider(self, label, min_value=None, max_value=None, value=None, step=None, **kw):
        self._rec("slider", label)
        return value if value is not None else min_value

    def checkbox(self, label, value=False, **kw):
        self._rec("checkbox", label)
        return value

    def date_input(self, label, value=None, **kw):
        self._rec("date_input", label)
        return value

    def text_input(self, label, value="", **kw):
        return value

    def number_input(self, label, value=0, **kw):
        return value

    def button(self, *a, **k):
        return False

    # ---- control flow / caching ----------------------------------------------------------------------
    def stop(self):
        raise StopExecution()

    def cache_data(self, *a, **k):
        if a and callable(a[0]) and not k:
            return a[0]
        return lambda f: f

    cache_resource = cache_data

    def set_page_config(self, **kw):
        self._rec("set_page_config", kw)

    def Page(self, source, title=None, default=False, **kw):
        page = SimpleNamespace(source=source, title=title, default=default)
        if default:
            self.default_page = page
        return page

    def navigation(self, pages, **kw):
        if isinstance(pages, dict):  # st.navigation({"Section": [pages]}) -> flat list, section order preserved
            pages = [pg for group in pages.values() for pg in group]
        self.nav_pages = list(pages)
        stub = self

        class _Nav:
            def run(self_inner):
                page = stub.default_page or pages[0]
                if callable(page.source):
                    page.source()
        return _Nav()

    # ---- everything else is just recorded --------------------------------------------------------------
    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)

        def call(*a, **k):
            self._rec(name, *a)
            return _Ctx(self)
        return call
