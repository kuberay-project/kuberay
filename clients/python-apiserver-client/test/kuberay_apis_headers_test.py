# (C) Copyright IBM Corp. 2024.
# Licensed under the Apache License, Version 2.0 (the “License”);
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#  http://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an “AS IS” BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

from unittest.mock import MagicMock, patch

import python_apiserver_client.kuberay_apis as kuberay_apis_module
from python_apiserver_client import KubeRayAPIs


def _mock_success_response():
    response = MagicMock()
    response.status_code = 200
    response.json.return_value = {"computeTemplates": []}
    return response


def _headers_from_mock_get(mock_get):
    assert mock_get.call_count >= 1
    return mock_get.call_args.kwargs["headers"]


@patch("python_apiserver_client.kuberay_apis.requests.get")
def test_client_with_token_sends_authorization(mock_get):
    mock_get.return_value = _mock_success_response()
    apis = KubeRayAPIs("http://a", token="token-a")
    apis.list_compute_templates()
    headers = _headers_from_mock_get(mock_get)
    assert headers["Authorization"] == "token-a"


@patch("python_apiserver_client.kuberay_apis.requests.get")
def test_client_without_token_does_not_send_authorization(mock_get):
    mock_get.return_value = _mock_success_response()
    KubeRayAPIs("http://a", token="token-a")
    mock_get.reset_mock()

    apis_b = KubeRayAPIs("http://b")
    apis_b.list_compute_templates()
    headers = _headers_from_mock_get(mock_get)
    assert "Authorization" not in headers


@patch("python_apiserver_client.kuberay_apis.requests.get")
def test_separate_clients_do_not_share_authorization(mock_get):
    mock_get.return_value = _mock_success_response()
    apis_a = KubeRayAPIs("http://a", token="token-a")
    KubeRayAPIs("http://c", token="token-c")

    mock_get.reset_mock()
    apis_a.list_compute_templates()
    headers = _headers_from_mock_get(mock_get)
    assert headers["Authorization"] == "token-a"


def test_module_level_headers_remain_immutable():
    original = kuberay_apis_module._headers.copy()
    KubeRayAPIs("http://a", token="token-a")
    KubeRayAPIs("http://b")
    KubeRayAPIs("http://c", token="token-c")
    assert kuberay_apis_module._headers == original
    assert "Authorization" not in kuberay_apis_module._headers
