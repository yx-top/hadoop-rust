// Fixture producer for rs_6_3_hadoop350.hex. Run against the unmodified
// hadoop-client-api-3.5.0.jar plus its ordinary runtime dependencies.
// javac -cp hadoop-client-api-3.5.0.jar EcVector.java
// java -cp '.:jars/*' EcVector > rs_6_3_hadoop350.hex
import org.apache.hadoop.io.erasurecode.ErasureCoderOptions;
import org.apache.hadoop.io.erasurecode.rawcoder.RSRawEncoder;
import org.apache.hadoop.io.erasurecode.rawcoder.util.RSUtil;

public class EcVector {
  public static void main(String[] args) throws Exception {
    byte[] matrix = new byte[54];
    RSUtil.genCauchyMatrix(matrix, 9, 6);
    print(matrix);
    byte[][] data = new byte[6][137], parity = new byte[3][137];
    for (int r = 0; r < 6; r++)
      for (int i = 0; i < 137; i++) data[r][i] = (byte)((r * 73 + i * 19) % 256);
    new RSRawEncoder(new ErasureCoderOptions(6, 3)).encode(data, parity);
    for (byte[] row : parity) print(row);
  }
  private static void print(byte[] bytes) {
    for (byte value : bytes) System.out.printf("%02x", value & 255);
    System.out.println();
  }
}
