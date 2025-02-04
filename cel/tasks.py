import json

from celery import shared_task


def chained_task():
    sql = 'SELECT DISTINCT(CUST_ID) FROM ACCOUNT_MASTER_TBL FETCH NEXT 2 ROWS ONLY'
    # get all customer ids
    from django.conf import settings
    from django.db import connections
    from celery import chain

    with connections[settings.DATABASE_AML_W].cursor() as cursor:
        cursor.execute(sql)
        cust_ids = cursor.fetchall()

        for cust_id in cust_ids:
            print(f'chaining for {cust_id[0]}')
            chain(long_running_task.s(cust_id[0]) | calculate_each_cust_json.s()).apply_async()

    # chain(long_running_task.s(), calculate_each_cust_json.s()).apply_async()

@shared_task
def long_running_task(cust_id):
    cust_id = str(cust_id)
    print(f'Processing customer: {cust_id}')
    chunk_size = 1000
    response_data = {}
    from django.conf import settings
    from django.db import connections
    import numpy as np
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
        from cel.views import TABLE_ACC_MASTER
        cursor.execute(f"SELECT COUNT(*) FROM {TABLE_ACC_MASTER} WHERE CUST_ID = '{cust_id}'")
        item = cursor.fetchone()
        if item:
            no_of_acc = item[0]

        # Process each chunk
        from cel.views import fetch_data_in_chunks
        from cel.views import CASH_TRANSACTION_HIST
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
                                             'total_amount': monthly_totals[0][i - 1][0],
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
                                            'total_amount': monthly_totals[0][i - 1][1],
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
        from cel.views import NONCASH_TRANSACTION_HIST
        for chunk in fetch_data_in_chunks(chunk_size=chunk_size, cust_id=cust_id, cursor=cursor, np=np,
                                          table=NONCASH_TRANSACTION_HIST, is_cash=False):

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
                    monthly_counts[1, i - 1, 0] += dated_chunk[dated_chunk[:, 3] == 'UPI-TXN'].shape[0]
                    monthly_totals[1, i - 1, 0] += np.sum(
                        dated_chunk[dated_chunk[:, 3] == 'UPI-TXN'][:, 1].astype(float))
                    ''' credit: 0 -> month: i - 1 -> imps '''
                    monthly_counts[2, i - 1, 0] += dated_chunk[dated_chunk[:, 3] == 'IMPS-TXN'].shape[0]
                    monthly_totals[2, i - 1, 0] += np.sum(
                        dated_chunk[dated_chunk[:, 3] == 'IMPS-TXN'][:, 1].astype(float))
                    ''' credit: 0 -> month: i - 1 -> neft '''
                    monthly_counts[3, i - 1, 0] += dated_chunk[dated_chunk[:, 3] == 'NEFT-RTGS'].shape[0]
                    monthly_totals[3, i - 1, 0] += np.sum(
                        dated_chunk[dated_chunk[:, 3] == 'NEFT-RTGS'][:, 1].astype(float))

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
                    monthly_counts[1, i - 1, 1] += dated_chunk[dated_chunk[:, 3] == 'UPI-TXN'].shape[0]
                    monthly_totals[1, i - 1, 1] += np.sum(
                        dated_chunk[dated_chunk[:, 3] == 'UPI-TXN'][:, 1].astype(float))
                    ''' credit: 0 -> month: i - 1 -> imps '''
                    monthly_counts[2, i - 1, 1] += dated_chunk[dated_chunk[:, 3] == 'IMPS-TXN'].shape[0]
                    monthly_totals[2, i - 1, 1] += np.sum(
                        dated_chunk[dated_chunk[:, 3] == 'IMPS-TXN'][:, 1].astype(float))
                    ''' credit: 0 -> month: i - 1 -> neft '''
                    monthly_counts[3, i - 1, 1] += dated_chunk[dated_chunk[:, 3] == 'NEFT-RTGS'].shape[0]
                    monthly_totals[3, i - 1, 1] += np.sum(
                        dated_chunk[dated_chunk[:, 3] == 'NEFT-RTGS'][:, 1].astype(float))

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

    return json.dumps(response_data, default=str), cust_id

@shared_task
def calculate_each_cust_json(args):
    final_res, cust_id = args
    # mkdir by cust_id
    import os
    from django.conf import settings

    # Make a folder inside your MEDIA_ROOT or any custom path
    customer_dir = os.path.join(settings.RESULTS_ROOT, str(cust_id))  # for example

    # Create the directory if it doesn't exist
    os.makedirs(customer_dir, exist_ok=True)
    file_path = os.path.join(customer_dir, 'res.json')

    # write json to file
    with open(file_path, 'w', encoding='utf-8') as f:
        f.write(final_res)