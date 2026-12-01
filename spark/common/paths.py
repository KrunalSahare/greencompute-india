"""Layer paths for Spark jobs. base can be hdfs://..., s3a://... or file:///... (local mode / tests)."""
from __future__ import annotations

from dataclasses import dataclass

from common.config import layer_uri, storage_base_uri


@dataclass(frozen=True)
class Paths:
    base: str

    @classmethod
    def default(cls, base: str | None = None) -> "Paths":
        return cls(base or storage_base_uri())

    def raw(self, dataset: str) -> str:
        return layer_uri("raw", dataset, self.base)

    def bronze(self, dataset: str) -> str:
        return layer_uri("bronze", dataset, self.base)

    def silver(self, name: str) -> str:
        return layer_uri("silver", name, self.base)

    def gold(self, name: str) -> str:
        return layer_uri("gold", name, self.base)

    def dq(self, name: str = "") -> str:
        return layer_uri("dq", name or None, self.base)


def add_common_args(parser):
    parser.add_argument("--base-uri", default=None,
                        help="storage base, e.g. hdfs://namenode:8020/greencompute or file:///tmp/gc (default: env/config)")
    parser.add_argument("--master", default=None, help="override Spark master, e.g. local[*]")
    return parser
