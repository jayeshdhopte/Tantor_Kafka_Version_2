import type { PropertyRow } from '../components/KafkaPropertyTable';

export type KafkaConfigKind = 'server' | 'broker' | 'controller' | 'zookeeper';
type KafkaDeploymentMode = 'kraft' | 'zookeeper';

export function defaultCommonRows(kind: KafkaConfigKind, mode: KafkaDeploymentMode): PropertyRow[] {
  if (mode === 'zookeeper' && kind === 'zookeeper') {
    return [
      { key: 'tickTime', value: '2000' },
      { key: 'initLimit', value: '5' },
      { key: 'syncLimit', value: '2' },
      { key: 'maxClientCnxns', value: '0' },
      { key: 'admin.enableServer', value: 'false' },
      { key: 'autopurge.purgeInterval', value: '1' },
      { key: 'autopurge.snapRetainCount', value: '10' },
      { key: '4lw.commands.whitelist', value: '*' },
    ];
  }

  if (mode === 'zookeeper' && kind !== 'server') return [];

  if (kind === 'controller') {
    return [
      { key: 'controller.quorum.election.timeout.ms', value: '5000' },
      { key: 'controller.quorum.fetch.timeout.ms', value: '5000' },
      { key: 'controller.quorum.election.backoff.max.ms', value: '5000' },
      { key: 'controller.quorum.request.timeout.ms', value: '10000' },
      { key: 'metadata.log.segment.bytes', value: '1073741824' },
      { key: 'metadata.log.segment.ms', value: '604800000' },
      { key: 'metadata.max.retention.bytes', value: '-1' },
      { key: 'metadata.max.retention.ms', value: '604800000' },
      { key: 'num.network.threads', value: '8' },
      { key: 'num.io.threads', value: '16' },
      { key: 'socket.send.buffer.bytes', value: '102400' },
      { key: 'socket.receive.buffer.bytes', value: '102400' },
      { key: 'socket.request.max.bytes', value: '104857600' },
    ];
  }

  const brokerRows: PropertyRow[] = [
    { key: 'num.partitions', value: '1' },
    { key: 'auto.create.topics.enable', value: 'false' },
    { key: 'default.replication.factor', value: '', required: true },
    { key: 'min.insync.replicas', value: '', required: true },
    { key: 'offsets.topic.replication.factor', value: '3' },
    { key: 'offsets.topic.num.partitions', value: '50' },
    { key: 'transaction.state.log.replication.factor', value: '3' },
    { key: 'transaction.state.log.min.isr', value: '2' },
    { key: 'message.max.bytes', value: '15728640' },
    { key: 'replica.fetch.max.bytes', value: '15728640' },
    { key: 'fetch.message.max.bytes', value: '15728640' },
    { key: 'socket.request.max.bytes', value: '104857600' },
    { key: 'log.segment.bytes', value: '1073741824' },
    { key: 'log.retention.hours', value: '72' },
    { key: 'log.retention.check.interval.ms', value: '300000' },
    { key: 'num.replica.fetchers', value: '4' },
    { key: 'replica.lag.time.max.ms', value: '30000' },
    { key: 'num.network.threads', value: '8' },
    { key: 'num.io.threads', value: '8' },
    { key: 'socket.send.buffer.bytes', value: '102400' },
    { key: 'socket.receive.buffer.bytes', value: '102400' },
    { key: 'group.initial.rebalance.delay.ms', value: '0' },
    { key: 'broker.rack', value: 'rack1' },
  ];

  if (kind === 'broker') return brokerRows;

  if (mode === 'zookeeper') {
    return [
      ...brokerRows,
      { key: 'zookeeper.connection.timeout.ms', value: '40000' },
    ];
  }

  return [
    ...brokerRows,
    { key: 'controller.quorum.election.timeout.ms', value: '5000' },
    { key: 'controller.quorum.fetch.timeout.ms', value: '5000' },
    { key: 'controller.quorum.election.backoff.max.ms', value: '5000' },
    { key: 'controller.quorum.request.timeout.ms', value: '10000' },
    { key: 'metadata.log.segment.bytes', value: '1073741824' },
    { key: 'metadata.log.segment.ms', value: '604800000' },
    { key: 'metadata.max.retention.bytes', value: '-1' },
    { key: 'metadata.max.retention.ms', value: '604800000' },
  ];
}
