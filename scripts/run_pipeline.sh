#!/usr/bin/env bash
set -euo pipefail
export AWS_DEFAULT_REGION=us-east-1

die() { echo "$1"; exit 1; }

EXEC=${1:-2}
[[ "$EXEC" =~ ^[1-4]$ ]] || die "Số executor phải từ 1 đến 4"

ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
echo "Account: $ACCOUNT | Region: $AWS_DEFAULT_REGION | $(date)"

BUCKET=""
for b in $(aws s3api list-buckets --query "Buckets[?starts_with(Name,'emr-spark-bigdata-')].Name" --output text); do
  if aws s3api head-object --bucket "$b" --key scripts/job_nyc.py >/dev/null 2>&1; then BUCKET=$b; break; fi
done
[ -n "$BUCKET" ] && [ "$BUCKET" != "None" ] || die "Không tìm thấy bucket emr-spark-bigdata-* có scripts/job_nyc.py"
aws s3api head-object --bucket "$BUCKET" --key input/nyc-rolling-sales.csv >/dev/null || die "Thiếu input/nyc-rolling-sales.csv"
echo "Bucket: $BUCKET"

SUBNET=$(aws ec2 describe-subnets --filters "Name=tag:Name,Values=emr-spark-bigdata*public*" \
  --query 'Subnets[0].SubnetId' --output text)
if [ "$SUBNET" = "None" ]; then
  SUBNET=$(aws ec2 describe-subnets --filters Name=default-for-az,Values=true Name=availability-zone,Values=us-east-1a \
    --query 'Subnets[0].SubnetId' --output text)
fi
[ "$SUBNET" != "None" ] || die "Không tìm thấy subnet"
echo "Subnet: $SUBNET"

LAST=$( { aws s3 ls "s3://$BUCKET/output/" || true
          aws emr list-clusters --query 'Clusters[].Name' --output text; } \
        | grep -oE 'run[0-9]+' | grep -oE '[0-9]+' | sort -n | tail -1 || true )
RUN=run$(( ${LAST:-0} + 1 ))
echo "Lần chạy: $RUN | Executor: $EXEC"

aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-encryption --bucket "$BUCKET" --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'

if [ "${KEEP:-0}" = 1 ]; then
  END=(--auto-termination-policy IdleTimeout=1800); ON_FAIL=CONTINUE
else
  END=(--auto-terminate); ON_FAIL=TERMINATE_CLUSTER
fi

EBS='EbsConfiguration={EbsBlockDeviceConfigs=[{VolumeSpecification={VolumeType=gp2,SizeInGB=18},VolumesPerInstance=1}]}'
CID=$(aws emr create-cluster --name "emr-spark-bigdata-$RUN" \
  --release-label emr-7.14.0 --applications Name=Spark \
  --log-uri "s3://$BUCKET/logs/" \
  --service-role EMR_DefaultRole \
  --ec2-attributes "InstanceProfile=EMR_EC2_DefaultRole,KeyName=vockey,SubnetId=$SUBNET" \
  --instance-groups \
    "InstanceGroupType=MASTER,InstanceCount=1,InstanceType=m4.large,$EBS" \
    "InstanceGroupType=CORE,InstanceCount=1,InstanceType=m4.large,$EBS" \
    "InstanceGroupType=TASK,InstanceCount=1,InstanceType=m4.large,$EBS" \
  --ebs-root-volume-size 15 \
  --steps "Type=Spark,Name=nyc,ActionOnFailure=$ON_FAIL,Args=[--deploy-mode,cluster,--num-executors,$EXEC,--executor-cores,1,--executor-memory,1536m,--driver-memory,1g,--conf,spark.dynamicAllocation.enabled=false,s3://$BUCKET/scripts/job_nyc.py,s3://$BUCKET/input/nyc-rolling-sales.csv,s3://$BUCKET/output/$RUN/]" \
  "${END[@]}" \
  --tags Project=emr-spark-bigdata Owner=Trong Environment=lab for-use-with-amazon-emr-managed-policies=true \
  --query ClusterId --output text)
echo "Cluster: $CID"

if [ "${KEEP:-0}" = 1 ]; then
  aws cloudwatch put-metric-alarm --alarm-name "emr-idle-$RUN" \
    --namespace AWS/ElasticMapReduce --metric-name IsIdle --dimensions "Name=JobFlowId,Value=$CID" \
    --statistic Average --period 300 --evaluation-periods 1 \
    --threshold 1 --comparison-operator GreaterThanOrEqualToThreshold
  exit 0
fi

aws emr wait cluster-terminated --cluster-id "$CID" || true
STATE=$(aws emr describe-cluster --cluster-id "$CID" --query 'Cluster.Status.State' --output text)
aws emr describe-cluster --cluster-id "$CID" --query 'Cluster.Status.[State,StateChangeReason.Message]' --output text
case "$STATE" in
  TERMINATED) ;;
  TERMINATED_WITH_ERRORS) die "Lỗi, xem log tại s3://$BUCKET/logs/$CID/" ;;
  *) die "Cluster đang ở trạng thái $STATE, kiểm tra trên console" ;;
esac

STEP=$(aws emr list-steps --cluster-id "$CID" \
  --query 'Steps[0].[Status.State,Status.Timeline.StartDateTime,Status.Timeline.EndDateTime]' --output text)
echo "$RUN $EXEC $CID $STEP" | tee -a ~/results.txt
aws s3 cp ~/results.txt "s3://$BUCKET/report/results.txt" --quiet
rm -rf "/tmp/$RUN"
aws s3 cp "s3://$BUCKET/output/$RUN/by_borough/" "/tmp/$RUN" --recursive --quiet
cat /tmp/"$RUN"/part-*.csv
