"""
   Copyright 2026 InfAI (CC SES)

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
"""
import os
import unittest
from unittest import mock

import mlflow
import ray

from operator_lib.util import Config, MLOperator
from operator_lib.util.op_ml import model_name

BAGGAGE = "automation_instance_id=i-1,pipeline_id=p,user_id=someone-else"


class _Operator(MLOperator):
    def infer(self, model, data, selector, device_id, timestamp):
        return None, None, None

    def train(self, model, logger):
        return None

    def need_retraining(self, model) -> bool:
        return False


class TestModelName(unittest.TestCase):
    def test_without_a_key_the_model_belongs_to_the_pipeline(self):
        for key in (None, "", "  "):
            self.assertEqual(model_name("p", "o", key, "u", {"automation_instance_id": "i"}), "pipeline-p_operator-o")

    def test_a_key_keeps_the_model_under_owner_and_instance(self):
        self.assertEqual(model_name("p", "o", "warmup", "u-1", {"automation_instance_id": "i-1"}),
                         "user-u-1_instance-i-1_key-warmup_operator-o")
        # The same on another pipeline: that is the point.
        self.assertEqual(model_name("p2", "o", "warmup", "u-1", {"automation_instance_id": "i-1"}),
                         model_name("p", "o", "warmup", "u-1", {"automation_instance_id": "i-1"}))

    def test_a_pipeline_of_no_instance_keeps_it_under_the_owner(self):
        self.assertEqual(model_name("p", "o", "k", "u", {}), "user-u_key-k_operator-o")
        self.assertEqual(model_name("p", "o", "k", "u", None), "user-u_key-k_operator-o")

    def test_without_an_owner_the_key_is_ignored(self):
        # Otherwise the configuration alone would name the model, also that of another user.
        for user in (None, ""):
            self.assertEqual(model_name("p", "o", "k", user, {"automation_instance_id": "i"}), "pipeline-p_operator-o")

    def test_a_key_cannot_leave_its_scope(self):
        self.assertEqual(model_name("p", "o", "a/b_key-x:1", "u/../v", {"automation_instance_id": "i 1"}),
                         "user-u____v_instance-i_1_key-a_b_key-x_1_operator-o")

    def test_init_reads_owner_and_instance_from_the_deployment(self):
        operator = _Operator()
        env = {"USER_ID": "u-1", "BAGGAGE": BAGGAGE}
        with mock.patch.dict(os.environ, env), mock.patch.object(mlflow, "set_tracking_uri"), \
                mock.patch.object(mlflow, "set_experiment") as set_experiment, mock.patch.object(ray, "shutdown"), \
                mock.patch.object(ray, "init"), mock.patch("operator_lib.util.op_base.OperatorBase.init"), \
                mock.patch.object(_Operator, "get_pipeline_id", return_value="p"), \
                mock.patch.object(_Operator, "get_operator_id", return_value="o"), \
                mock.patch.object(_Operator, "_MLOperator__load_model", return_value=object(), create=True), \
                mock.patch.object(_Operator, "start", create=True):
            operator.config = Config({"model_key": "warmup"})
            try:
                operator.init()
            except Exception:
                # Only the name matters here; what init does after it needs a cluster.
                pass
        self.assertEqual(operator.model_id, "user-u-1_instance-i-1_key-warmup_operator-o")
        set_experiment.assert_called_once_with("user-u-1_instance-i-1_key-warmup_operator-o")


if __name__ == "__main__":
    unittest.main()
