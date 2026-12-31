"""MLflow pyfunc for the volatility model. Logged as code, so it must not import the project package."""

from typing import Any

import lightgbm as lgb
import numpy as np
import pandas as pd
from mlflow.models import set_model
from mlflow.pyfunc.model import PythonModel, PythonModelContext

EPS = 1e-6


class VolatilityModel(PythonModel):
    """LightGBM trained on log(rv + EPS); predicts rv_next_5m on the original scale."""

    def load_context(self, context: PythonModelContext) -> None:
        self.booster = lgb.Booster(model_file=context.artifacts["booster"])

    def predict(
        self, context: PythonModelContext, model_input: pd.DataFrame, params: dict[str, Any] | None = None
    ) -> Any:
        # Columns in training order; symbol back to a category, mapped to the training categories by LightGBM.
        x = model_input[self.booster.feature_name()].copy()
        x["symbol"] = x["symbol"].astype("category")
        return np.clip(np.exp(self.booster.predict(x)) - EPS, 0.0, None)


set_model(VolatilityModel())
