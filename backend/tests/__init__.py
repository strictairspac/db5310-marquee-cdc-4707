"""Test package.

The production store talks to MySQL through SQLAlchemy.  When the dependency
is unavailable (for example, the standard-library-only CI used for the
handover logic), install a minimal ``text`` stub so the modules still import;
the behavioural tests drive everything through :mod:`tests.fakestore`.
"""

import sys
import types

try:
    import sqlalchemy  # noqa: F401
except ModuleNotFoundError:
    stub = types.ModuleType('sqlalchemy')
    stub.text = lambda statement: statement
    sys.modules.setdefault('sqlalchemy', stub)
