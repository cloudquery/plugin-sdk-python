import pyarrow as pa

from cloudquery.sdk.schema import Column, Table
from cloudquery.sdk.schema.resource import Resource


def test_resource_to_arrow_record_with_list_columns():
    table = Table(
        "test_table",
        [
            Column("strings", pa.list_(pa.string())),
            Column("ints", pa.list_(pa.int64())),
            Column("empty", pa.list_(pa.string())),
            Column("null", pa.list_(pa.string())),
            Column("unset", pa.list_(pa.string())),
        ],
    )
    resource = Resource(table, None, None)
    resource.set("strings", ["a", None, "b"])
    resource.set("ints", [1, 2])
    resource.set("empty", [])
    resource.set("null", None)
    assert resource.to_arrow_record() == pa.record_batch(
        [[["a", None, "b"]], [[1, 2]], [[]], [None], [None]],
        schema=table.to_arrow_schema(),
    )
