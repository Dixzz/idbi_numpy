from pprint import pprint

from django.db.models import Count, Sum
from django.utils import timezone
from django.views.decorators.csrf import csrf_exempt
from rest_framework import serializers
from rest_framework import status
from rest_framework.decorators import api_view
from rest_framework.response import Response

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
def fetch_data_in_chunks(cursor, chunk_size, cust_id, table, np):
    offset = 0
    while True:
        sql = f"SELECT CRE_DEB_FLG, TRAN_AMOUNT, TRAN_DATE, TRAN_CHANNEL FROM {table} WHERE TRAN_CUST_ID = {cust_id} OFFSET {offset} ROWS FETCH NEXT {chunk_size} ROWS ONLY"
        cursor.execute(sql)
        item = cursor.fetchall()
        if not item:
            break
        yield np.array(item)
        offset += chunk_size


TABLE_ACC_MASTER = r'ACCOUNT_MASTER_TBL' #ACCOUNT_MASTER
CASH_TRANSACTION_HIST = r'TRANSACTION_HIST_TBL' #CASH_TRANSACTION_HIST
NONCASH_TRANSACTION_HIST = r'TRANSACTION_HIST_TBL' #NONCASH_TRANSACTION_HIST
@api_view(['GET'])
@csrf_exempt
def index(request):
    if request.method == 'GET':
        cust_id = '694986059'
        # cust_id = ' 72476570'


        from django.db import connections
        import numpy as np
        import datetime
        from django.conf import settings

        chunk_size = 1000
        response_data = {}
        with connections[settings.DATABASE_AML_W].cursor() as cursor:
            # 0 - credit, 1 - debit
            ''' in a given time period `amount` of transactions occurred '''
            monthly_totals = np.zeros((4, 12, 2), dtype=float)

            ''' in a given time period `number` of transactions occurred '''
            monthly_counts = np.zeros((4, 12, 2), dtype=int)

            # Initialize min and max values
            min_credit = np.inf
            min_debit = np.inf
            max_credit = -np.inf
            max_debit = -np.inf

            c_last_max_tran_date = None
            nc_last_max_tran_date = None

            no_of_acc = 0
            cursor.execute(f"SELECT COUNT(*) FROM {TABLE_ACC_MASTER} WHERE CUST_ID = '{cust_id}'")
            item = cursor.fetchone()
            if item:
                no_of_acc = item[0]

            # Process each chunk
            for chunk in fetch_data_in_chunks(chunk_size=chunk_size, cust_id=cust_id, cursor=cursor, np=np,
                                              table=CASH_TRANSACTION_HIST):

                trans_all_max = chunk[:, 2].max()
                if c_last_max_tran_date is None:
                    c_last_max_tran_date = trans_all_max
                c_last_max_tran_date = max(c_last_max_tran_date, trans_all_max)
                # Separate credit and debit transactions
                credit_transactions = chunk[chunk[:, 0] == 'C']
                debit_transactions = chunk[chunk[:, 0] == 'D']

                # if chunk_count > 0:
                #     chunk_avg = chunk_avg + (chunk_sum / chunk_count)

                # Update min and max for credit
                if credit_transactions.size > 0:
                    min_credit = min(min_credit, credit_transactions[:, 1].min())
                    max_credit = max(max_credit, credit_transactions[:, 1].max())

                    # get sum and count of transactions of each month and ignore the column values use simply shape[0] and sum()
                    for i in range(1, 13):
                        dated_chunk = credit_transactions[
                            np.where(credit_transactions[:, 2].astype('datetime64[M]').astype(int) % 12 + 1 == i)]

                        ''' credit: 0 -> month: i - 1 -> total'''
                        monthly_counts[0, i - 1, 0] += dated_chunk.shape[0]
                        monthly_totals[0, i - 1, 0] += np.sum(dated_chunk[:, 1].astype(float))

                        ''' credit: 0 -> month: i - 1 -> upi '''
                        # monthly_counts[1, i - 1, 0] += dated_chunk[dated_chunk[:, 3] == 'TS1'].shape[0]
                        # monthly_totals[1, i - 1, 0] += np.sum(
                        #     dated_chunk[dated_chunk[:, 3] == 'TS1'][:, 1].astype(float))
                        # ''' credit: 0 -> month: i - 1 -> imps '''
                        # monthly_counts[2, i - 1, 0] += dated_chunk[dated_chunk[:, 3] == 'TS2'].shape[0]
                        # monthly_totals[2, i - 1, 0] += np.sum(
                        #     dated_chunk[dated_chunk[:, 3] == 'TS2'][:, 1].astype(float))
                        # ''' credit: 0 -> month: i - 1 -> neft '''
                        # monthly_counts[3, i - 1, 0] += dated_chunk[dated_chunk[:, 3] == 'TS3'].shape[0]
                        # monthly_totals[3, i - 1, 0] += np.sum(
                        #     dated_chunk[dated_chunk[:, 3] == 'TS3'][:, 1].astype(float))

                # Update min and max for debit
                if debit_transactions.size > 0:
                    min_debit = min(min_debit, debit_transactions[:, 1].min())
                    max_debit = max(max_debit, debit_transactions[:, 1].max())

                    # get sum and count of transactions of each month and ignore the column values use simply shape[0] and sum()
                    for i in range(1, 13):
                        dated_chunk = debit_transactions[
                            np.where(debit_transactions[:, 2].astype('datetime64[M]').astype(int) % 12 + 1 == i)]
                        # monthly_counts[i - 1, 1] += dated_chunk.shape[0]
                        # monthly_totals[i - 1, 1] += np.sum(dated_chunk[:, 1].astype(float))

                        ''' credit: 0 -> month: i - 1 -> total'''
                        monthly_counts[0, i - 1, 1] += dated_chunk.shape[0]
                        monthly_totals[0, i - 1, 1] += np.sum(dated_chunk[:, 1].astype(float))

                        ''' credit: 0 -> month: i - 1 -> upi '''
                        monthly_counts[1, i - 1, 1] += dated_chunk[dated_chunk[:, 3] == 'TS1'].shape[0]
                        monthly_totals[1, i - 1, 1] += np.sum(
                            dated_chunk[dated_chunk[:, 3] == 'TS1'][:, 1].astype(float))
                        ''' credit: 0 -> month: i - 1 -> imps '''
                        monthly_counts[2, i - 1, 1] += dated_chunk[dated_chunk[:, 3] == 'TS2'].shape[0]
                        monthly_totals[2, i - 1, 1] += np.sum(
                            dated_chunk[dated_chunk[:, 3] == 'TS2'][:, 1].astype(float))
                        ''' credit: 0 -> month: i - 1 -> neft '''
                        monthly_counts[3, i - 1, 1] += dated_chunk[dated_chunk[:, 3] == 'TS3'].shape[0]
                        monthly_totals[3, i - 1, 1] += np.sum(
                            dated_chunk[dated_chunk[:, 3] == 'TS3'][:, 1].astype(float))

            # monthly avg rounded to 2 decimal places
            # monthly_averages = np.round(monthly_totals / monthly_counts, 2)
            monthly_averages = np.divide(monthly_totals, monthly_counts, out=np.zeros_like(monthly_totals),
                                         where=monthly_counts != 0)
            monthly_averages = np.round(monthly_averages, 2)

            # Prepare the response data
            response_data.update({
                'cust_id': cust_id,
                'total_accounts': no_of_acc,
                'c_last_max_tran_date': c_last_max_tran_date.date() if c_last_max_tran_date is not None else None
            })

            if max_credit != -np.inf and min_credit != np.inf:
                response_data['c-credit'] = {'min': min_credit if min_credit != np.inf else None,
                                             'max': max_credit if max_credit != -np.inf else None,
                                             'total_txn_count': monthly_counts[0, :, 0].sum(),
                                             'stats': {i: {
                                                 'average': monthly_averages[0][i - 1][0],
                                                 'total_amount': round(monthly_totals[0][i - 1][0], 2),
                                                 'txn_count': monthly_counts[0][i - 1][0],
                                                 # 'upi': {
                                                 #     'average': monthly_averages[1][i - 1][0],
                                                 #     'total_amount': monthly_totals[1][i - 1][0],
                                                 #     'txn_count': monthly_counts[1][i - 1][0],
                                                 # },
                                                 # 'imps': {
                                                 #     'average': monthly_averages[2][i - 1][0],
                                                 #     'total_amount': monthly_totals[2][i - 1][0],
                                                 #     'txn_count': monthly_counts[2][i - 1][0],
                                                 # },
                                                 # 'neft': {
                                                 #     'average': monthly_averages[3][i - 1][0],
                                                 #     'total_amount': monthly_totals[3][i - 1][0],
                                                 #     'txn_count': monthly_counts[3][i - 1][0],
                                                 # },
                                             } for i in range(1, 13)}}

            if max_debit != -np.inf and min_debit != np.inf:
                response_data['c-debit'] = {'min': min_debit if min_debit != np.inf else None,
                                            'max': max_debit if max_debit != -np.inf else None,
                                            'total_txn_count': monthly_counts[0, :, 1].sum(),
                                            'stats': {i: {
                                                'average': monthly_averages[0][i - 1][1],
                                                'total_amount': round(monthly_totals[0][i - 1][1], 2),
                                                'txn_count': monthly_counts[0][i - 1][1]
                                            } for i in range(1, 13)}}

        with connections[settings.DATABASE_AML_W].cursor() as cursor:

            # 0 - credit, 1 - debit
            ''' in a given time period `amount` of transactions occurred '''
            monthly_totals = np.zeros((4, 12, 2), dtype=float)

            ''' in a given time period `number` of transactions occurred '''
            monthly_counts = np.zeros((4, 12, 2), dtype=int)

            min_credit = np.inf
            min_debit = np.inf
            max_credit = -np.inf
            max_debit = -np.inf

            # Process each chunk
            for chunk in fetch_data_in_chunks(chunk_size=chunk_size, cust_id=cust_id, cursor=cursor, np=np,
                                              table=NONCASH_TRANSACTION_HIST):

                trans_all_max = chunk[:, 2].max()
                if nc_last_max_tran_date is None:
                    nc_last_max_tran_date = trans_all_max
                nc_last_max_tran_date = max(nc_last_max_tran_date, trans_all_max)
                # Separate credit and debit transactions
                credit_transactions = chunk[chunk[:, 0] == 'C']
                debit_transactions = chunk[chunk[:, 0] == 'D']

                # if chunk_count > 0:
                #     chunk_avg = chunk_avg + (chunk_sum / chunk_count)

                # Update min and max for credit
                if credit_transactions.size > 0:
                    min_credit = min(min_credit, credit_transactions[:, 1].min())
                    max_credit = max(max_credit, credit_transactions[:, 1].max())

                    # get sum and count of transactions of each month and ignore the column values use simply shape[0] and sum()
                    for i in range(1, 13):
                        dated_chunk = credit_transactions[
                            np.where(credit_transactions[:, 2].astype('datetime64[M]').astype(int) % 12 + 1 == i)]

                        ''' credit: 0 -> month: i - 1 -> total'''
                        monthly_counts[0, i - 1, 0] += dated_chunk.shape[0]
                        monthly_totals[0, i - 1, 0] += np.sum(dated_chunk[:, 1].astype(float))

                        ''' credit: 0 -> month: i - 1 -> upi '''
                        monthly_counts[1, i - 1, 0] += dated_chunk[dated_chunk[:, 3] == 'TS1'].shape[0]
                        monthly_totals[1, i - 1, 0] += np.sum(
                            dated_chunk[dated_chunk[:, 3] == 'TS1'][:, 1].astype(float))
                        ''' credit: 0 -> month: i - 1 -> imps '''
                        monthly_counts[2, i - 1, 0] += dated_chunk[dated_chunk[:, 3] == 'TS2'].shape[0]
                        monthly_totals[2, i - 1, 0] += np.sum(
                            dated_chunk[dated_chunk[:, 3] == 'TS2'][:, 1].astype(float))
                        ''' credit: 0 -> month: i - 1 -> neft '''
                        monthly_counts[3, i - 1, 0] += dated_chunk[dated_chunk[:, 3] == 'TS3'].shape[0]
                        monthly_totals[3, i - 1, 0] += np.sum(
                            dated_chunk[dated_chunk[:, 3] == 'TS3'][:, 1].astype(float))

                # Update min and max for debit
                if debit_transactions.size > 0:
                    min_debit = min(min_debit, debit_transactions[:, 1].min())
                    max_debit = max(max_debit, debit_transactions[:, 1].max())

                    # get sum and count of transactions of each month and ignore the column values use simply shape[0] and sum()
                    for i in range(1, 13):
                        dated_chunk = debit_transactions[
                            np.where(debit_transactions[:, 2].astype('datetime64[M]').astype(int) % 12 + 1 == i)]
                        # monthly_counts[i - 1, 1] += dated_chunk.shape[0]
                        # monthly_totals[i - 1, 1] += np.sum(dated_chunk[:, 1].astype(float))

                        ''' credit: 0 -> month: i - 1 -> total'''
                        monthly_counts[0, i - 1, 1] += dated_chunk.shape[0]
                        monthly_totals[0, i - 1, 1] += np.sum(dated_chunk[:, 1].astype(float))

                        ''' credit: 0 -> month: i - 1 -> upi '''
                        monthly_counts[1, i - 1, 1] += dated_chunk[dated_chunk[:, 3] == 'TS1'].shape[0]
                        monthly_totals[1, i - 1, 1] += np.sum(
                            dated_chunk[dated_chunk[:, 3] == 'TS1'][:, 1].astype(float))
                        ''' credit: 0 -> month: i - 1 -> imps '''
                        monthly_counts[2, i - 1, 1] += dated_chunk[dated_chunk[:, 3] == 'TS2'].shape[0]
                        monthly_totals[2, i - 1, 1] += np.sum(
                            dated_chunk[dated_chunk[:, 3] == 'TS2'][:, 1].astype(float))
                        ''' credit: 0 -> month: i - 1 -> neft '''
                        monthly_counts[3, i - 1, 1] += dated_chunk[dated_chunk[:, 3] == 'TS3'].shape[0]
                        monthly_totals[3, i - 1, 1] += np.sum(
                            dated_chunk[dated_chunk[:, 3] == 'TS3'][:, 1].astype(float))

            # monthly avg rounded to 2 decimal places
            # monthly_averages = np.round(monthly_totals / monthly_counts, 2)
            monthly_averages = np.divide(monthly_totals, monthly_counts, out=np.zeros_like(monthly_totals),
                                         where=monthly_counts != 0)
            monthly_averages = np.round(monthly_averages, 2)

            if max_credit != -np.inf and min_credit != np.inf:
                response_data['nc-credit'] = {'min': min_credit if min_credit != np.inf else None,
                                              'max': max_credit if max_credit != -np.inf else None,
                                              # 'total_txn_count': monthly_counts[0].sum(),
                                              # 'total_txn_count': monthly_counts[0][:, 1][0].sum(),
                                              'total_txn_count': monthly_counts[0, :, 0].sum(),
                                              'stats': {i: {
                                                  'average': monthly_averages[0][i - 1][0],
                                                  'total_amount': monthly_totals[0][i - 1][0],
                                                  'txn_count': monthly_counts[0][i - 1][0],
                                                  'others': {
                                                      'average': round((monthly_totals[0][i - 1][0] - (
                                                              monthly_totals[1][i - 1][0] +
                                                              monthly_totals[2][i - 1][0] +
                                                              monthly_totals[3][i - 1][0])) / (
                                                                         monthly_counts[0][i - 1][0] - (
                                                                         monthly_counts[1][i - 1][0] +
                                                                         monthly_counts[2][i - 1][0] +
                                                                         monthly_counts[3][i - 1][0]
                                                                 )
                                                                 ), 2) if monthly_counts[0][i - 1][0] > 0 else 0,
                                                      'total_amount': round(monthly_totals[0][i - 1][0] - (
                                                              monthly_totals[1][i - 1][0] +
                                                              monthly_totals[2][i - 1][0] +
                                                              monthly_totals[3][i - 1][0]
                                                      ), 2),
                                                      'txn_count': monthly_counts[0][i - 1][0] - (
                                                              monthly_counts[1][i - 1][0] +
                                                              monthly_counts[2][i - 1][0] +
                                                              monthly_counts[3][i - 1][0]
                                                      ),
                                                  },
                                                  'upi': {
                                                      'average': monthly_averages[1][i - 1][0],
                                                      'total_amount': monthly_totals[1][i - 1][0],
                                                      'txn_count': monthly_counts[1][i - 1][0],
                                                  },
                                                  'imps': {
                                                      'average': monthly_averages[2][i - 1][0],
                                                      'total_amount': monthly_totals[2][i - 1][0],
                                                      'txn_count': monthly_counts[2][i - 1][0],
                                                  },
                                                  'neft': {
                                                      'average': monthly_averages[3][i - 1][0],
                                                      'total_amount': monthly_totals[3][i - 1][0],
                                                      'txn_count': monthly_counts[3][i - 1][0],
                                                  },
                                              } for i in range(1, 13)}}

            if max_debit != -np.inf and min_debit != np.inf:
                response_data['nc-debit'] = {'min': min_debit if min_debit != np.inf else None,
                                             'max': max_debit if max_debit != -np.inf else None,
                                             # 'total_txn_count': monthly_counts[:, 1][0].sum(),
                                             # 'total_txn_count': monthly_counts[0][:, 1][1].sum(),
                                             'total_txn_count': monthly_counts[0, :, 1].sum(),
                                             'stats': {i: {
                                                 'average': monthly_averages[0][i - 1][1],
                                                 'total_amount': monthly_totals[0][i - 1][1],
                                                 'txn_count': monthly_counts[0][i - 1][1],
                                                 'others': {
                                                     'average': round((monthly_totals[0][i - 1][1] - (
                                                             monthly_totals[1][i - 1][1] +
                                                             monthly_totals[2][i - 1][1] +
                                                             monthly_totals[3][i - 1][1])) / (
                                                                        monthly_counts[0][i - 1][1] - (
                                                                        monthly_counts[1][i - 1][1] +
                                                                        monthly_counts[2][i - 1][1] +
                                                                        monthly_counts[3][i - 1][1]
                                                                )
                                                                )) if monthly_counts[0][i - 1][1] > 0 else 0,
                                                     'total_amount': monthly_totals[0][i - 1][1] - (
                                                             monthly_totals[1][i - 1][1] +
                                                             monthly_totals[2][i - 1][1] +
                                                             monthly_totals[3][i - 1][1]
                                                     ),
                                                     'txn_count': monthly_counts[0][i - 1][1] - (
                                                             monthly_counts[1][i - 1][1] +
                                                             monthly_counts[2][i - 1][1] +
                                                             monthly_counts[3][i - 1][1]
                                                     ),
                                                 },
                                                 'upi': {
                                                     'average': monthly_averages[1][i - 1][1],
                                                     'total_amount': monthly_totals[1][i - 1][1],
                                                     'txn_count': monthly_counts[1][i - 1][1],
                                                 },
                                                 'imps': {
                                                     'average': monthly_averages[2][i - 1][1],
                                                     'total_amount': monthly_totals[2][i - 1][1],
                                                     'txn_count': monthly_counts[2][i - 1][1],
                                                 },
                                                 'neft': {
                                                     'average': monthly_averages[3][i - 1][1],
                                                     'total_amount': monthly_totals[3][i - 1][1],
                                                     'txn_count': monthly_counts[3][i - 1][1],
                                                 },
                                             } for i in range(1, 13)}}
        response_data[
            'nc_last_max_tran_date'] = nc_last_max_tran_date.date() if nc_last_max_tran_date is not None else None
        return Response(response_data, status=status.HTTP_200_OK)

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
