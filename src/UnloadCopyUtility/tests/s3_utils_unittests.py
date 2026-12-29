import os
import sys
from unittest import TestCase
from unittest.mock import Mock

import boto3
from botocore.stub import Stubber

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from util.s3_utils import S3Helper


class TestDeleteS3Prefix(TestCase):
    def test_deletes_every_page_of_the_listing(self):
        helper = S3Helper('us-east-1')
        helper.s3_client = boto3.client('s3', region_name='us-east-1', aws_access_key_id='x', aws_secret_access_key='x')
        stubber = Stubber(helper.s3_client)
        listing = {'Bucket': 'bucket', 'Prefix': 'stage/'}
        for key, params, next_page in [
            ('stage/a', listing, {'IsTruncated': True, 'NextContinuationToken': 't'}),
            ('stage/b', dict(listing, ContinuationToken='t'), {'IsTruncated': False}),
        ]:
            stubber.add_response('list_objects_v2', dict(next_page, KeyCount=1, Contents=[{'Key': key}]), params)
            stubber.add_response('delete_objects', {}, {'Bucket': 'bucket', 'Delete': {'Objects': [{'Key': key}]}})

        with stubber:
            helper.delete_s3_prefix(Mock(dataStagingRoot='s3://bucket/stage/', dataStagingPath='s3://bucket/stage/db'))
            stubber.assert_no_pending_responses()
