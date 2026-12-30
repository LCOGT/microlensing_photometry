import logging
from unittest.mock import Mock

import pytest
import requests

from image_reduction.IO import tom_utils


@pytest.mark.parametrize('status', [201, 400])
def test_upload_after_failed_dataproduct_lookup(tmp_path, monkeypatch, caplog, status):
    lightcurve = tmp_path / 'event_test.csv'
    lightcurve.write_text('time,flux\n1,2\n2,3\n3,4\n4,5\n5,6\n')
    config = tmp_path / 'tom.yaml'
    config.write_text('url: https://tom.invalid/\ntom_user_id: test\ntom_password: test\n')
    params = {
        'file_path': str(lightcurve),
        'target_name': 'event',
        'data_label': 'test',
        'tom_config_file': str(config),
    }
    calls = []

    def request(self, method, url, **kwargs):
        calls.append(method.upper())
        if url.endswith('api/targets'):
            target = Mock(status_code=200)
            target.json.return_value = {'results': [{'id': 1, 'groups': []}]}
            return target
        if method.upper() == 'GET':
            raise requests.ConnectionError()
        return Mock(status_code=status, url=url, text='response body')

    monkeypatch.setattr(requests.Session, 'request', request)
    log = logging.getLogger(__name__)
    with caplog.at_level(logging.INFO, logger=__name__):
        tom_utils.upload_lightcurve.fn(params, log=log)

    assert calls == ['GET', 'GET', 'POST']
    assert 'completely unreachable' not in caplog.text
    assert 'Could not list existing' in caplog.text
    assert 'Searching TOM' not in caplog.text
    assert 'HTTP ' + str(status) in caplog.text
    assert 'response body' not in caplog.text
    if status == 201:
        assert 'Uploaded lightcurve' in caplog.text
    else:
        assert 'Uploaded lightcurve' not in caplog.text
        assert 'upload failed' in caplog.text
