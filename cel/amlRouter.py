from django.conf import settings
from cel.models import AlertMasterModel, StrRequestDtlsModel


class AmlRouter(object):
    def db_for_read(self, model, **hints):
        if model._meta.db_table in [AlertMasterModel._meta.db_table, StrRequestDtlsModel._meta.db_table]:
            return settings.DATABASE_AML
        return None
