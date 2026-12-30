"""The old name of :mod:`hexbuild`, kept so that existing code still runs (#427).

``cng_datasets.x.y`` is the same module object as ``hexbuild.x.y``, not a second
copy of it: state, classes and monkeypatches are shared whichever name is used.
"""

import importlib
import importlib.util
import sys
from importlib.abc import Loader, MetaPathFinder

import hexbuild
from hexbuild import __version__  # noqa: F401

_OLD = __name__ + "."


class _AliasLoader(Loader):
    def __init__(self, target):
        self.target = target

    def create_module(self, spec):
        module = importlib.import_module(self.target)
        self._spec = module.__spec__
        return module

    def exec_module(self, module):
        # Already run under its real name. The import system has just replaced
        # its spec with the alias's, so put the real one back.
        module.__spec__ = self._spec

    def get_code(self, fullname):
        """For ``python -m cng_datasets.x``."""
        return importlib.util.find_spec(self.target).loader.get_code(self.target)


class _AliasFinder(MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if not fullname.startswith(_OLD):
            return None
        real_name = "hexbuild." + fullname[len(_OLD):]
        real = importlib.util.find_spec(real_name)
        if real is None:
            return None
        return importlib.util.spec_from_loader(
            fullname, _AliasLoader(real_name), origin=real.origin,
            is_package=real.submodule_search_locations is not None)


sys.meta_path.insert(0, _AliasFinder())


def __getattr__(name):
    return getattr(hexbuild, name)
