"""Spark MLlib model registry for the healthcare demo ML pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from pyspark.ml.classification import (
    DecisionTreeClassifier,
    LogisticRegression,
    MultilayerPerceptronClassifier,
    OneVsRest,
    RandomForestClassifier,
)


@dataclass(frozen=True)
class ModelSpec:
    key: str
    display_name: str
    factory: Callable[[int, int], object]
    supports_feature_importance: bool = False


def _logistic_regression(_feature_count: int, _class_count: int):
    return LogisticRegression(
        featuresCol="features",
        labelCol="label",
        predictionCol="prediction",
        probabilityCol="probability",
        maxIter=80,
        regParam=0.02,
        elasticNetParam=0.0,
        family="multinomial",
    )


def _one_vs_rest_logistic(_feature_count: int, _class_count: int):
    classifier = LogisticRegression(
        featuresCol="features",
        labelCol="label",
        predictionCol="prediction",
        probabilityCol="probability",
        maxIter=80,
        regParam=0.02,
    )
    return OneVsRest(
        classifier=classifier,
        featuresCol="features",
        labelCol="label",
        predictionCol="prediction",
    )


def _decision_tree(_feature_count: int, _class_count: int):
    return DecisionTreeClassifier(
        featuresCol="features",
        labelCol="label",
        predictionCol="prediction",
        maxDepth=8,
        minInstancesPerNode=2,
        seed=42,
    )


def _random_forest(_feature_count: int, _class_count: int):
    return RandomForestClassifier(
        featuresCol="features",
        labelCol="label",
        predictionCol="prediction",
        numTrees=220,
        maxDepth=10,
        minInstancesPerNode=2,
        featureSubsetStrategy="sqrt",
        seed=42,
    )


def _multilayer_perceptron(feature_count: int, class_count: int):
    hidden_one = max(8, min(64, feature_count * 2))
    hidden_two = max(4, min(32, feature_count))
    return MultilayerPerceptronClassifier(
        featuresCol="features",
        labelCol="label",
        predictionCol="prediction",
        layers=[feature_count, hidden_one, hidden_two, class_count],
        maxIter=120,
        blockSize=64,
        seed=42,
    )


MODEL_REGISTRY: dict[str, ModelSpec] = {
    "logistic_regression": ModelSpec(
        key="logistic_regression",
        display_name="Spark Logistic Regression",
        factory=_logistic_regression,
        supports_feature_importance=True,
    ),
    "one_vs_rest_logistic": ModelSpec(
        key="one_vs_rest_logistic",
        display_name="Spark One-vs-Rest Logistic Regression",
        factory=_one_vs_rest_logistic,
    ),
    "decision_tree": ModelSpec(
        key="decision_tree",
        display_name="Spark Decision Tree",
        factory=_decision_tree,
        supports_feature_importance=True,
    ),
    "random_forest": ModelSpec(
        key="random_forest",
        display_name="Spark Random Forest",
        factory=_random_forest,
        supports_feature_importance=True,
    ),
    "multilayer_perceptron": ModelSpec(
        key="multilayer_perceptron",
        display_name="Spark Multilayer Perceptron",
        factory=_multilayer_perceptron,
    ),
}


def available_model_keys(_include_optional: bool = True) -> list[str]:
    return list(MODEL_REGISTRY)


def get_model_spec(model_key: str) -> ModelSpec:
    try:
        return MODEL_REGISTRY[model_key]
    except KeyError as exc:
        valid = ", ".join(MODEL_REGISTRY)
        raise ValueError(f"Unknown model '{model_key}'. Valid models: {valid}") from exc
