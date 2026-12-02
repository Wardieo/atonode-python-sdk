from unittest.mock import Mock
from uuid import uuid4

import pytest
from test_experiences import options

from exprts_ai import ProjectDatasetClient, ProjectPipelineClient


def test_bulk_download_preserves_lineage_deduplicates_and_bounds_files(tmp_path):
    client = ProjectDatasetClient(**options())
    did, vid, fid = (str(uuid4()) for _ in range(3))
    manifest = {
        "artifacts": [{"file_id": fid, "size_bytes": 3}],
        "sources": [{"files": [{"id": fid, "verified_bytes": 3, "name": "../../escape"}]}],
    }
    client.manifest = Mock(return_value={"data": manifest})
    storage = Mock()
    client.download_version(did, vid, tmp_path, storage_client=storage, max_bytes=3)
    storage.download_file.assert_called_once_with(fid, tmp_path / (fid + ".bin"), max_bytes=3)
    assert (tmp_path / "manifest.json").exists()
    storage.reset_mock()
    with pytest.raises(ValueError):
        client.download_version(did, vid, tmp_path, storage_client=storage, max_bytes=2)
    storage.download_file.assert_not_called()


def test_dataset_and_pipeline_scope_paths_reject_invalid_identifiers():
    client = ProjectDatasetClient(**options())
    assert client._base.endswith("/datasets")
    with pytest.raises(ValueError):
        client.dataset("../escape")
    pipeline = ProjectPipelineClient(**options())
    assert pipeline._base.endswith("/pipelines")
    with pytest.raises(ValueError):
        pipeline.retry_delivery("not-a-uuid")
