import csv
import os

def save_to_csv(data, filename):
    dir_path = os.path.dirname(filename)

    if dir_path:
        os.makedirs(dir_path, exist_ok=True)

    with open(filename, mode="w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerows(data)