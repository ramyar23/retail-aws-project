import boto3

glue = boto3.client("glue", region_name="ap-south-1")

def lambda_handler(event, context):
    try:
        response = glue.start_job_run(
            JobName="retail_glue_job"
        )

        return {
            "statusCode": 200,
            "message": "Glue Job Started",
            "jobRunId": response["JobRunId"]
        }

    except Exception as e:
        return {
            "statusCode": 500,
            "error": str(e)
        }