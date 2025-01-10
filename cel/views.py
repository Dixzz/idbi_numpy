from django.db.models import Count, Sum
from django.utils import timezone
from django.views.decorators.csrf import csrf_exempt
from rest_framework import serializers
from rest_framework import status
from rest_framework.decorators import api_view
from rest_framework.response import Response
from pprint import pprint

from .models import AlertMasterModel, StrRequestDtlsModel


# celery -A foo worker -l info -E --pool=solo

class MySerializer(serializers.Serializer):
    user_id = serializers.CharField(max_length=50)
    role = serializers.CharField(max_length=50)

    # defaults to iso861
    time = serializers.SerializerMethodField()

    def get_time(self, obj):
        return timezone.datetime.fromisoformat(self.initial_data['time'])

    # def validate_user_id(self, value):
    #     """
    #     Check that the blog post is about Django.
    #     """
    #     if 'django' not in value.lower():
    #         raise serializers.ValidationError("Blog post is not about Django")
    #     return value

# Function to fetch data in chunks
def fetch_data_in_chunks(cursor, chunk_size, np):
    offset = 0
    while True:
        cursor.execute(f"SELECT CRE_DEB_FLG, TRAN_AMOUNT, TRAN_DATE FROM CASH_TRANSACTION_HIST OFFSET {offset} ROWS FETCH NEXT {chunk_size} ROWS ONLY")
        item = cursor.fetchall()
        if not item:
            break
        yield np.array(item)
        offset += chunk_size


DATABASE_AML = 'aml'
@api_view(['POST', 'GET'])
@csrf_exempt
def index(request):
    if request.method == 'GET':
        from django.db import connections
        import numpy as np
        chunk_size = 1000
        import datetime
        # get two dates now and 3 months ago
        datetime.datetime(year=2024, month=1)
        now = datetime.datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        start_date = now - datetime.timedelta(days=90)
        end_date = now

        with connections[DATABASE_AML].cursor() as cursor:

            # Initialize min and max values
            min_credit = np.inf
            max_credit = -np.inf
            min_debit = np.inf
            max_debit = -np.inf
            chunk_avg = 0

            # Process each chunk
            for chunk in fetch_data_in_chunks(chunk_size=chunk_size, cursor=cursor, np=np):

                # now get average count of transactions using column 2 in chunk
                filtered_chunk = chunk[(chunk[:, 2] >= start_date) & (chunk[:, 2] <= end_date)]
                chunk_sum = np.sum(filtered_chunk[:, 1].astype(float))
                chunk_count = filtered_chunk.shape[0]

                # Separate credit and debit transactions
                credit_transactions = chunk[chunk[:, 0] == 'C', 1].astype(float)
                debit_transactions = chunk[chunk[:, 0] == 'D', 1].astype(float)

                # Update min and max for credit
                if credit_transactions.size > 0:
                    min_credit = min(min_credit, credit_transactions.min())
                    max_credit = max(max_credit, credit_transactions.max())

                # Update min and max for debit
                if debit_transactions.size > 0:
                    min_debit = min(min_debit, debit_transactions.min())
                    max_debit = max(max_debit, debit_transactions.max())

            # Prepare the response data
            response_data = {
                'credit': {'min': min_credit, 'max': max_credit},
                'debit': {'min': min_debit, 'max': max_debit}
            }

            # Return the response
            return Response(response_data, status=status.HTTP_200_OK)

            cursor.execute("SELECT TRAN_AMOUNT FROM CASH_TRANSACTION_HIST")
            data = cursor.fetchall()
            # numpy_array = np.array([row[0] for row in data])
            numpy_array = np.array(data)
            # now return min, max
            return Response({
                'min': numpy_array.min(),
                'max': numpy_array.max()
            }, status=status.HTTP_200_OK)

    serializer = MySerializer(data=request.data)
    pprint(f'initial_data ${serializer.initial_data}')
    if not serializer.is_valid():
        return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

    user_id = serializer.data['user_id']
    role = serializer.data['role']
    time = serializer.data['time']
    ogQs = AlertMasterModel.objects.filter(c_role=role)

    dummyStartDate = '04-01-2024'
    paramStartDateFormat = '%d-%m-%Y %H:%M:%S'

    endDate = timezone.datetime.strptime(dummyStartDate + ' ' + '23:59:59', paramStartDateFormat)
    startDate = endDate.replace(hour=0, minute=0, second=0) - timezone.timedelta(days=3)
    # endDate = (startDate + timezone.timedelta(days=3)).replace(hour=23, minute=59, second=59)

    openTicketList = ogQs.filter(generated_time__range=(startDate, endDate)).values('alertStatus').annotate(
        count=Count('alertStatus'))

    if not openTicketList.exists():
        return Response({'error': 'No open tickets found'}, status=status.HTTP_400_BAD_REQUEST)
    ''' gets count by alertStatus '''
    # AlertMasterModel.objects.filter(generated_time__range=(startDate, endDate)).values(
    # 'alertStatus').annotate(count=Count('alertStatus'))

    groupedKeyPair = dict.fromkeys(['E', 'C', 'O', 'H', 'R', 'G', 'U'], 0)
    groupedKeyPair.update({item['alertStatus']: item['count'] for item in openTicketList.order_by()})

    totAlertOpenToday = groupedKeyPair['O']
    # totOpenAlertCount = totAlertOpenToday
    totAlertDisposed = openTicketList.aggregate(s=Sum('count'))['s'] - totAlertOpenToday
    totEscalatedCount = groupedKeyPair['E']
    totNotSuspiciousCount = groupedKeyPair['C']
    totHoldCount = groupedKeyPair['H']
    totRaiseSTRCount = groupedKeyPair['R']
    totAgreedCount = groupedKeyPair['G']
    totSuspiciousCount = groupedKeyPair['U']
    strPendingList = StrRequestDtlsModel.objects.filter(user_id=user_id, req_status='2').count()

    return Response({
        'totAlertOpenToday': totAlertOpenToday,
        'totAlertDisposed': totAlertDisposed,
        'totEscalatedCount': totEscalatedCount,
        'totHoldCount': totHoldCount,
        'totRaiseSTRCount': totRaiseSTRCount,
        'totAgreedCount': totAgreedCount,
        'totSuspiciousCount': totSuspiciousCount,
        'strPendingList': strPendingList,
    }, status=status.HTTP_200_OK)
    # SELECT * FROM alert_master WHERE CURRENT_ROLE = :currentRole and ALERT_STATUS = :alertStatus and
    # generated_time BETWEEN :startDate AND :endDate

    # print(foo.delay('hey...'))
    # AlertMasterModel.objects.filter(userId=pk.id, generated_time__range=(startDate, endDate))
    # print(AlertMasterModel.objects.using('aml').all())
