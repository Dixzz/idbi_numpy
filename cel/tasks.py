from celery import shared_task
import time

@shared_task
def long_running_task():
    print('Task started')
    time.sleep(60)  # Simulate a long task, e.g., 1 minute of work
    print('Task completed')
    return 'Task finished'