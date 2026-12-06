import os

from output_files import HEADER, TEMP_PREFIX, atomic_output


directory = "./output"

with atomic_output("merged.tsv") as merged:
    merged.write(HEADER)
    for file in os.listdir(directory):
        if file.startswith(TEMP_PREFIX):
            continue
        print(file)
        with open(os.path.join(directory, file), encoding='utf8') as source:
            next(source, None)
            for datum in source:
                if datum == HEADER or datum == '\n':
                    continue
                merged.write(datum)
