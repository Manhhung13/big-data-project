import pytest
from stock_pipeline.streaming import prune_materialized_views


def test_only_old_numeric_view_batches_can_be_removed():
    class FS:
        deleted = []
        def child_directories(self, root):
            return [(name, root + '/' + name) for name in
                    ['batch=0', 'batch=1', 'batch=2', 'batch=3', 'batch=4', 'archive', 'batch=../bronze']]
        def delete(self, path, recursive):
            self.deleted.append(path)
    fs = FS()
    assert prune_materialized_views(fs, '/lake/checkpoint', 4) == ['batch=0', 'batch=1']
    assert fs.deleted == ['/lake/checkpoint/views/batch=0', '/lake/checkpoint/views/batch=1']
    with pytest.raises(ValueError):
        prune_materialized_views(fs, '/lake/checkpoint', 4, keep=1)
