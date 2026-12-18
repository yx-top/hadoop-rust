import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.server.namenode.NameNode;
import org.apache.hadoop.hdfs.server.datanode.DataNode;
import java.nio.file.*;
import java.net.URI;
import java.util.*;

/** Disposable official services; no service implementation is changed. */
public final class ReferenceServer {
  public static void main(String[] args) throws Exception {
    org.apache.hadoop.metrics2.lib.DefaultMetricsSystem.setMiniClusterMode(true);
    Path root=Paths.get(args[0]).toAbsolutePath(); Files.createDirectories(root);
    Configuration conf=new Configuration(false);
    conf.set("fs.defaultFS","hdfs://127.0.0.1:0");
    conf.set("dfs.namenode.rpc-address","127.0.0.1:0");
    conf.set("dfs.namenode.http-address","127.0.0.1:0");
    conf.set("dfs.namenode.name.dir",root.resolve("name").toUri().toString());
    conf.set("dfs.namenode.edits.dir",root.resolve("name").toUri().toString());
    conf.set("dfs.namenode.support.allow.format","true");
    conf.set("dfs.permissions.enabled","false");
    conf.setBoolean("dfs.namenode.acls.enabled",true);
    conf.setBoolean("dfs.namenode.xattrs.enabled",true);
    conf.set("hadoop.security.authentication","simple");
    conf.set("dfs.namenode.safemode.threshold-pct","0");
    conf.set("dfs.replication","3");
    conf.set("dfs.namenode.replication.min","3");
    conf.set("dfs.namenode.fs-limits.min-block-size","4096");
    conf.set("dfs.blocksize","262144");
    conf.set("dfs.client.use.datanode.hostname","false");
    conf.set("dfs.datanode.hostname","127.0.0.1");
    conf.set("dfs.datanode.address","127.0.0.1:0");
    conf.set("dfs.datanode.ipc.address","127.0.0.1:0");
    conf.set("dfs.datanode.http.address","127.0.0.1:0");
    conf.set("dfs.datanode.https.address","127.0.0.1:0");
    conf.set("dfs.datanode.max.locked.memory","0");
    conf.set("dfs.namenode.datanode.registration.ip-hostname-check","false");
    conf.set("dfs.heartbeat.interval","1");
    conf.set("dfs.datanode.disk.check.min.gap","0");
    NameNode nn=null; List<DataNode> dns=new ArrayList<>();
    try {
      NameNode.format(conf);
      nn=NameNode.createNameNode(new String[0],conf);
      String address="127.0.0.1:"+nn.getNameNodeAddress().getPort();
      conf.set("fs.defaultFS","hdfs://"+address);conf.set("dfs.namenode.rpc-address",address);
      for(int i=0;i<3;i++){
        Configuration dc=new Configuration(conf);
        dc.set("dfs.datanode.data.dir",root.resolve("dn-"+i).toUri().toString());
        DataNode dn=DataNode.createDataNode(new String[0],dc);
        if(dn==null)throw new IllegalStateException("DataNode startup returned null");dns.add(dn);
      }
      try(DistributedFileSystem fs=(DistributedFileSystem)org.apache.hadoop.fs.FileSystem.newInstance(new URI("hdfs://"+address),conf)){
        long deadline=System.nanoTime()+60_000_000_000L;
        while(fs.getDataNodeStats(HdfsConstants.DatanodeReportType.LIVE).length!=3){if(System.nanoTime()>deadline)throw new IllegalStateException("three live DataNodes timeout");Thread.sleep(100);}
        fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
        byte[] fixture=new byte[12037];for(int i=0;i<fixture.length;i++)fixture[i]=(byte)((i*31+7)%251);
        Files.write(root.resolve("known-12037.bin"),fixture);
        fs.mkdirs(new org.apache.hadoop.fs.Path("/migration-fixture"));
        try(org.apache.hadoop.fs.FSDataOutputStream out=fs.create(new org.apache.hadoop.fs.Path("/migration-fixture/known-12037.bin"),true,4096,(short)3,4096)){out.write(fixture);out.hsync();}
        byte[] actual=new byte[fixture.length];try(org.apache.hadoop.fs.FSDataInputStream in=fs.open(new org.apache.hadoop.fs.Path("/migration-fixture/known-12037.bin"))){in.readFully(actual);if(in.read()!=-1||!Arrays.equals(fixture,actual))throw new AssertionError("fixture content mismatch");}
        org.apache.hadoop.fs.Path file = new org.apache.hadoop.fs.Path("/migration-fixture/known-12037.bin");
        fs.setXAttr(file, "user.check", new byte[]{0, 7, (byte)255, 32});
        fs.setAcl(file, org.apache.hadoop.fs.permission.AclEntry.parseAclSpec(
            "user::rw-,user:reader:rw-,group::---,mask::r--,other::---", true));
        fs.setAcl(file.getParent(), org.apache.hadoop.fs.permission.AclEntry.parseAclSpec(
            "user::rwx,group::r-x,other::r-x,default:user::rwx,default:user:reader:r-x,default:group::r-x,default:mask::r-x,default:other::---", true));
        if (!Arrays.equals(fs.getXAttr(file,"user.check"), new byte[]{0,7,(byte)255,32})
            || fs.getAclStatus(file).getEntries().size() != 2
            || fs.getAclStatus(file.getParent()).getEntries().size() != 5)
          throw new AssertionError("reference ACL/xattr round-trip");
      }
      Files.writeString(root.resolve("ready.json"),"{\"namenode\":\""+address+"\",\"datanodes\":3,\"hadoop\":\"3.5.0\",\"loopback_only\":true}");
      long deadline=System.nanoTime()+600_000_000_000L;
      while(!Files.exists(root.resolve("stop"))&&System.nanoTime()<deadline)Thread.sleep(100);
      try(DistributedFileSystem fs=(DistributedFileSystem)org.apache.hadoop.fs.FileSystem.newInstance(new URI("hdfs://"+address),conf)){
        fs.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER);fs.saveNamespace();
      }
    } finally {for(DataNode dn:dns)dn.shutdown();if(nn!=null)nn.stop();}
  }
}
