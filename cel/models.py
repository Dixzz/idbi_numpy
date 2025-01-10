from django.db import models
from django.db.models import Subquery, OuterRef


# Create your models here.

class StrRequestDtlsModel(models.Model):
    req_id = models.CharField(primary_key=True, max_length=30)
    req_status = models.CharField(max_length=1)
    user_id = models.CharField(max_length=20)

    class Meta:
        db_table = 'str_request_dtls'
        managed = False


class AlertMasterModel(models.Model):
    user_id = models.CharField(primary_key=True, max_length=100, )

    '''
    stored in `Date` auto convert to datetime.date(YYYY, M, D)
    '''
    c_role = models.CharField(max_length=100, db_column='current_role')
    generated_time = models.DateTimeField(null=False, blank=False)
    alertStatus = models.CharField(max_length=2, db_column='alert_status')
    objects = models.Manager()

    class Meta:
        db_table = 'alert_master'
        # db_table = '"alert_master"'
        # app_label = 'alert_master'
        managed = False

        # db_table = '"OTHER_USER"."NAME_ONLY_SEEMS_OVER_30"'
