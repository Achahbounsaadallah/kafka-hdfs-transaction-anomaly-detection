
import subprocess
import uuid


def run_command(command, **kwargs):
    return subprocess.run(
        command,
        check=True,
        capture_output=True,
        text=True,
        **kwargs
    )


def test_hdfs_write_and_read(tmp_path):

    test_id = str(uuid.uuid4())

    local_file = tmp_path / "transactions_test.jsonl"

    container_file = f"/tmp/{test_id}.jsonl"

    hdfs_directory = f"/ci-tests/{test_id}"

    hdfs_file = f"{hdfs_directory}/transactions_test.jsonl"

    content = (
        '{"transaction_id":"TRX_TEST_001",'
        '"customer_id":"CUST_TEST",'
        '"total_amount":15000}\n'
    )

    # 1. Create local test file
    local_file.write_text(content, encoding="utf-8")

    try:

        # 2. Copy the file into the NameNode container
        run_command([
            "docker", "cp",
            str(local_file),
            f"namenode:{container_file}"
        ])

        # 3. Create an HDFS directory
        run_command([
            "docker", "exec", "namenode",
            "hdfs", "dfs",
            "-mkdir", "-p", hdfs_directory
        ])

        # 4. Upload the file to HDFS
        run_command([
            "docker", "exec", "namenode",
            "hdfs", "dfs",
            "-put", container_file, hdfs_file
        ])

        # 5. Read the file from HDFS
        result = run_command([
            "docker", "exec", "namenode",
            "hdfs", "dfs",
            "-cat", hdfs_file
        ])

        # 6. Verify the content
        assert result.stdout == content

    finally:

        # 7. Clean up HDFS test directory
        subprocess.run(
            [
                "docker", "exec", "namenode",
                "hdfs", "dfs",
                "-rm", "-r", "-f", hdfs_directory
            ],
            capture_output=True,
            text=True
        )

        # Remove temporary file from container
        subprocess.run(
            ["docker", "exec", "namenode", "rm", "-f", container_file],
            capture_output=True,
            text=True
        )
