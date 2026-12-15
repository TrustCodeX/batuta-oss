import json
import os
import time

from celery import Celery
from celery.signals import task_postrun, worker_ready
from kombu import Exchange, Queue

broker = 'amqp://bench:benchmark-local-only@batuta-celery-rabbit:5672//'
app = Celery('benchmark', broker=broker,
             backend='db+postgresql://celery:benchmark-local-only@batuta-celery-pg/celery')
app.conf.update(
    task_queues=(Queue('bench', Exchange('bench', type='direct', durable=True),
                       routing_key='bench', durable=True,
                       queue_arguments={'x-queue-type': 'quorum'}),),
    task_default_queue='bench',
    task_default_delivery_mode='persistent',
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    worker_enable_prefetch_count_reduction=False,
    broker_transport_options={'confirm_publish': True},
    database_engine_options={'pool_pre_ping': False},
    worker_send_task_events=False,
    task_send_sent_event=False,
)

def emit(name, record):
    fd = os.open('/tmp/' + name + '.jsonl', os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, (json.dumps(record) + '\n').encode())
    finally:
        os.close(fd)

@worker_ready.connect
def ready(sender=None, **_):
    emit('ready', str(sender.hostname))

@app.task(name='benchmark.process')
def process(identifier):
    started = time.time_ns()
    time.sleep(.005)
    return {'result': 'ok', 'started_ns': started}

@task_postrun.connect
def done(task_id=None, retval=None, state=None, **_):
    if state == 'SUCCESS':
        emit('results', [task_id, retval['started_ns'], time.time_ns()])
