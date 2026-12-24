"""Delta table paths and replay-safe writes. Use a single writer per lake."""

from delta.tables import DeltaTable


def read(spark, lake, name):
    return spark.read.format("delta").load(str(lake / name.replace(".", "/")))


def write(df, lake, name, keys=(), replaces=None):
    """Merge on `keys`, or rebuild the table when there are none.

    `replaces` is a condition on the target `t`, naming the rows this write
    stands for completely. A stored row there that `df` no longer has is deleted.
    """
    path = str(lake / name.replace(".", "/"))
    if keys and DeltaTable.isDeltaTable(df.sparkSession, path):
        table = DeltaTable.forPath(df.sparkSession, path)
        equal = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)
        changed = " OR ".join(
            f"NOT (t.`{c}` <=> s.`{c}`)" for c in df.columns if c not in keys
        )
        merge = table.alias("t").merge(df.alias("s"), equal)
        if changed:
            merge = merge.whenMatchedUpdateAll(condition=changed)
        merge = merge.whenNotMatchedInsertAll()
        if replaces:
            merge = merge.whenNotMatchedBySourceDelete(condition=replaces)
        merge.execute()
    else:
        writer = df.write.format("delta").mode("overwrite")
        if (
            not keys
        ):  # Derived snapshots are rebuilt completely, including their schema.
            writer = writer.option("overwriteSchema", "true")
        writer.save(path)
