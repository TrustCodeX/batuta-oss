INSERT INTO batuta_record(bucket,record_key,payload,run_created_at)
SELECT 'runs',md5(i::text),jsonb_build_object('id',md5(i::text),'status','COMPLETED','definition',jsonb_build_object('name','demo','version',1,'steps',jsonb_build_array(jsonb_build_object('type','WORKER','queue','demo','id','demo','input',jsonb_build_object('a','b')))),
'input',jsonb_build_object('id',i,'extra',repeat('x',335),'args',jsonb_build_object('k',54,'m',true)),'output',jsonb_build_object('value',repeat('a',650),'a','b','details',jsonb_build_array(1,2,3,4,5)),
'createdAt','2026-09-01T00:00:00Z','updatedAt','2026-09-01T00:00:00Z','tasks',jsonb_build_object('demo',jsonb_build_array(jsonb_build_object('id',md5(i::text),'status','COMPLETED','type','WORKER','ref','demo','input',jsonb_build_object('id',i),'output',jsonb_build_object('value',repeat('a',530),'a','b','details',jsonb_build_array(1,2,3,4,5)),'attempt',1,'createdAt',now()))),
'history',(select jsonb_agg(jsonb_build_object('at',now(),'message',repeat('a',40))) from generate_series(1,6))),now()-interval '100 days' FROM generate_series(1,1000000) i;
INSERT INTO batuta_record SELECT 'workers',md5(i::text),jsonb_build_object('id',md5(i::text),'queue','demo','seenAt',now()) FROM generate_series(1,4143) i;
INSERT INTO batuta_record SELECT 'scheduleExecutions',md5(i::text),jsonb_build_object('executionId',md5(i::text),'workflowId',md5(i::text),'state','COMPLETED','workflowName','demo','scheduleName','periodic','scheduledAt',now(),'executedAt',now()) FROM generate_series(1,3323) i;
UPDATE batuta_revision SET revision=revision+1;
