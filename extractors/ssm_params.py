import boto3

ssm_client = boto3.client("ssm", region_name="eu-central-1")


def get_parameters(name):
    """this gets connection details for postgres database"""
    parameter = ssm_client.get_parameter(Name=name)
    return parameter["Parameter"]["Value"]


credentials = get_parameters("/production/supabase/database/credentials")
print(type(credentials))
