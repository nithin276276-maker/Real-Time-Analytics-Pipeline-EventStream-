import json

file_path = "C:\\RTA_EventStream\\US_recipes.json"

# Load existing file
with open(file_path, "r") as f:
    data = json.load(f)

# Update keys
updated_data = {}
offset = 8541

for key, value in data.items():
    new_key = str(int(key) + offset)
    updated_data[new_key] = value

# Overwrite the same file
with open(file_path, "w") as f:
    json.dump(updated_data, f, indent=4)

print("File updated in-place successfully!")