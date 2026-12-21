from unittest.mock import Mock

from snakemake_storage_plugin_azure import StorageObject


def test_download_streams_to_local_file(tmp_path):
    target = tmp_path / "artifact"
    obj = Mock()
    obj.blob_path = "runs/artifact"
    obj.local_path.return_value = target
    downloader = obj.blob_client.return_value.download_blob.return_value

    def readinto(stream):
        for chunk in (b"first", b"second"):
            stream.write(chunk)

    downloader.readinto.side_effect = readinto
    StorageObject.download_blob_from_storage(obj)
    assert target.read_bytes() == b"firstsecond"
    obj.blob_client.assert_called_once_with(blob_path="runs/artifact")
    downloader.readall.assert_not_called()
