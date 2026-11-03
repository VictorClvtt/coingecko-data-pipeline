import os
import glob


def resolve_run_file(path, run_id=None):
    """
    Resolve a fonte de dados de uma execução.

    Prioridade:
    1. CSV: <run_id>.csv
    2. Diretório de Parquet associado ao run_id
    3. Qualquer CSV disponível
    4. Qualquer estrutura Parquet disponível

    Retorna:
        (run_id, data_path)

    data_path pode ser:
        - caminho para um arquivo CSV
        - caminho para um diretório contendo arquivos Parquet
    """

    # ---------------------------------------------------------
    # Caso tenha run_id: procura especificamente essa execução
    # ---------------------------------------------------------
    if run_id:
        # 1. Procura CSV
        csv_pattern = os.path.join(path, "**", f"{run_id}.csv")
        csv_files = glob.glob(csv_pattern, recursive=True)

        if csv_files:
            file_path = max(csv_files, key=os.path.getmtime)
            return run_id, file_path

        # 2. Procura diretório com o nome do run_id
        dir_pattern = os.path.join(path, "**", run_id)
        directories = [
            p for p in glob.glob(dir_pattern, recursive=True)
            if os.path.isdir(p)
        ]

        if directories:
            parquet_files = []

            for directory in directories:
                parquet_files.extend(
                    glob.glob(
                        os.path.join(directory, "**", "*.parquet"),
                        recursive=True
                    )
                )

            if parquet_files:
                return run_id, max(
                    directories,
                    key=os.path.getmtime
                )

        raise FileNotFoundError(
            f"Nenhum CSV ou dataset Parquet encontrado "
            f"para run_id={run_id}"
        )

    # ---------------------------------------------------------
    # Sem run_id: procura qualquer CSV
    # ---------------------------------------------------------
    csv_pattern = os.path.join(path, "**", "*.csv")
    csv_files = glob.glob(csv_pattern, recursive=True)

    if csv_files:
        file_path = max(csv_files, key=os.path.getmtime)

        run_id = os.path.splitext(
            os.path.basename(file_path)
        )[0]

        return run_id, file_path

    # ---------------------------------------------------------
    # Sem CSV: procura estruturas Parquet
    # ---------------------------------------------------------
    parquet_pattern = os.path.join(path, "**", "*.parquet")
    parquet_files = glob.glob(parquet_pattern, recursive=True)

    if parquet_files:
        # Encontra o diretório raiz comum dos arquivos parquet.
        # Isso permite tratar uma estrutura particionada como
        # um único dataset.
        parquet_files.sort(key=os.path.getmtime, reverse=True)

        latest_file = parquet_files[0]
        dataset_path = os.path.dirname(latest_file)

        # Sobe enquanto houver arquivos parquet nos diretórios.
        while True:
            parent = os.path.dirname(dataset_path)

            parent_parquets = glob.glob(
                os.path.join(parent, "*.parquet")
            )

            if not parent_parquets:
                break

            dataset_path = parent

        run_id = os.path.basename(dataset_path)

        return run_id, dataset_path

    raise FileNotFoundError(
        f"Nenhum CSV ou arquivo Parquet encontrado em {path}"
    )
