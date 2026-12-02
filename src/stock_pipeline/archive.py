"""Lưu snapshot Parquet gốc bất biến trên HDFS, kiểm SHA-256 từng file."""
import hashlib
from pathlib import Path
from stock_batch.storage.fs import FileSystem


def archive_source(spark, cfg, source, snapshot):
    if not snapshot or any(c not in 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_' for c in snapshot):
        raise ValueError('Snapshot name may contain only letters, digits, - and _')
    source = Path(source).resolve()
    files = sorted(source.rglob('*.parquet'))
    if not files:
        raise ValueError('No source Parquet to archive')
    root = cfg['project']['data_root'] + '/bronze/source_snapshots/' + snapshot
    fs = FileSystem(spark, root)
    jvm = spark._jvm
    manifest = {}
    total = 0
    for path in files:
        relative = path.relative_to(source).as_posix()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        target = root + '/' + relative
        jpath = jvm.org.apache.hadoop.fs.Path(target)
        hfs = jpath.getFileSystem(spark._jsc.hadoopConfiguration())
        if not hfs.exists(jpath):
            hfs.mkdirs(jpath.getParent())
            hfs.copyFromLocalFile(False, False, jvm.org.apache.hadoop.fs.Path(str(path)), jpath)
        stream = hfs.open(jpath)
        try:
            actual = jvm.org.apache.commons.codec.digest.DigestUtils.sha256Hex(stream)
        finally:
            stream.close()
        if actual != digest:
            raise RuntimeError(f'Archive hash mismatch: {relative}; existing file was preserved')
        total += path.stat().st_size
        manifest[relative] = digest
    report = dict(snapshot=snapshot, files=len(files), bytes=total, source_sha256=manifest,
                  hdfs_root=root, policy='immutable source Parquet; SHA-256 verified after copy')
    fs.write_json(root + '/manifest.json', report, overwrite=True)
    return {k: v for k, v in report.items() if k != 'source_sha256'}
