"""Explicit v1 public surface; changes require compatibility review."""

from dataclasses import fields, is_dataclass
from enum import Enum
import importlib
import inspect
import json
from pathlib import Path
import re
import unittest


def signature(value):
    try:
        # Bound standard-library random defaults include process-specific addresses.
        return re.sub(r" at 0x[0-9a-fA-F]+", "", str(inspect.signature(value)))
    except (TypeError, ValueError):
        return None


def public_surface(package):
    result = {}
    special = {"__call__", "__enter__", "__exit__", "__aenter__", "__aexit__"}
    for name in sorted(package.__all__):
        value = getattr(package, name)
        record = {"signature": signature(value), "async": inspect.iscoroutinefunction(value)}
        if inspect.isclass(value):
            record["bases"] = [base.__module__ + "." + base.__qualname__ for base in value.__bases__]
            if is_dataclass(value):
                record["fields"] = [field.name for field in fields(value)]
                record["frozen"] = value.__dataclass_params__.frozen
            if issubclass(value, Enum):
                record["values"] = {key: member.value for key, member in value.__members__.items()}
            names = {key for base in value.__mro__ if base.__module__.startswith(package.__name__ + ".")
                     for key in vars(base) if not key.startswith("_") or key in special}
            members = {}
            for key in sorted(names):
                static = inspect.getattr_static(value, key)
                member = getattr(value, key)
                if isinstance(static, property):
                    members[key] = {"property": signature(static.fget), "writable": static.fset is not None}
                elif callable(member):
                    members[key] = {"signature": signature(member), "async": inspect.iscoroutinefunction(member)}
            record["members"] = members
        result[name] = record
    return result


class PublicAPITests(unittest.TestCase):
    def test_v1_public_contract(self):
        package = importlib.import_module("serve_runner")
        expected = json.loads((Path(__file__).with_name("contracts") / "public-api-v1.json").read_text())
        actual = public_surface(package)
        self.assertEqual(set(actual), set(expected), "public exports changed; review compatibility policy")
        for name in expected:
            with self.subTest(export=name):
                self.assertEqual(actual[name], expected[name])
