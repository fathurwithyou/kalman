from common import registry
from training import splits, train

version = train.train_and_register(splits.read("train"), source="splits/train")
print(f"model v{version} promoted={registry.promote(version)}")
