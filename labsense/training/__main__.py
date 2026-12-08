from labsense import registry
from labsense.training.train import read_split, train_and_register

version = train_and_register(read_split("train"), source="splits/train")
print(f"model v{version} promoted={registry.gate(version)}")
