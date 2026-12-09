// Generate independent SQL crypto fixtures with Bouncy Castle bcprov-jdk18on 1.80.
// javac -cp /tmp/mydb/sm-crypto/bcprov-jdk18on-1.80.jar -d /tmp/mydb/sm-crypto scripts/SmCryptoVectors.java
// java -cp /tmp/mydb/sm-crypto:/tmp/mydb/sm-crypto/bcprov-jdk18on-1.80.jar SmCryptoVectors
// The generated private key is public test material (scalar 1), never a real key.
import java.math.BigInteger;
import java.security.*;
import javax.crypto.Cipher;
import javax.crypto.spec.*;
import org.bouncycastle.asn1.*;
import org.bouncycastle.asn1.gm.GMObjectIdentifiers;
import org.bouncycastle.asn1.gm.GMNamedCurves;
import org.bouncycastle.crypto.engines.SM2Engine;
import org.bouncycastle.crypto.params.*;
import org.bouncycastle.crypto.signers.SM2Signer;
import org.bouncycastle.crypto.util.*;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.util.encoders.Hex;

public class SmCryptoVectors {
    static String hex(byte[] data) { return Hex.toHexString(data); }
    public static void main(String[] args) throws Exception {
        Security.addProvider(new BouncyCastleProvider());
        var curve = GMNamedCurves.getByName("sm2p256v1");
        var domain = new ECNamedDomainParameters(GMObjectIdentifiers.sm2p256v1, curve);
        var privateKey = new ECPrivateKeyParameters(BigInteger.ONE, domain);
        var publicKey = new ECPublicKeyParameters(curve.getG(), domain);
        byte[] message = Hex.decode("00616263ff00e4b8ade69687");
        String secret = hex(PrivateKeyInfoFactory.createPrivateKeyInfo(privateKey).getEncoded());
        String pub = hex(SubjectPublicKeyInfoFactory.createSubjectPublicKeyInfo(publicKey).getEncoded());
        System.out.println("{\"source\":\"Bouncy Castle bcprov-jdk18on 1.80; scripts/SmCryptoVectors.java; test scalar 1\",");
        System.out.println("\"private_key_der\":\""+secret+"\",\"public_key_der\":\""+pub+"\",\"message\":\""+hex(message)+"\",");
        var engine = new SM2Engine(SM2Engine.Mode.C1C3C2);
        engine.init(true, new ParametersWithRandom(publicKey, new SecureRandom()));
        byte[] raw = engine.processBlock(message, 0, message.length);
        var seq = new ASN1EncodableVector();
        seq.add(new ASN1Integer(new BigInteger(1, java.util.Arrays.copyOfRange(raw,1,33))));
        seq.add(new ASN1Integer(new BigInteger(1, java.util.Arrays.copyOfRange(raw,33,65))));
        seq.add(new DEROctetString(java.util.Arrays.copyOfRange(raw,65,97)));
        seq.add(new DEROctetString(java.util.Arrays.copyOfRange(raw,97,raw.length)));
        System.out.println("\"ciphertext_der\":\""+hex(new DERSequence(seq).getEncoded())+"\",\"signatures\":[");
        byte[][] ids = {"1234567812345678".getBytes(java.nio.charset.StandardCharsets.US_ASCII), new byte[0], Hex.decode("0075736572ff")};
        boolean comma = false;
        for (byte[] id : ids) {
            for (byte[] msg : new byte[][] {message, new byte[0]}) {
                var signer = new SM2Signer();
                signer.init(true, new ParametersWithID(new ParametersWithRandom(privateKey, new SecureRandom()),id));
                signer.update(msg,0,msg.length);
                System.out.print(comma ? "," : ""); comma = true;
                System.out.println("{\"id\":\""+hex(id)+"\",\"message\":\""+hex(msg)+"\",\"signature\":\""+hex(signer.generateSignature())+"\"}");
            }
        }
        System.out.println("],\"sm4\":[");
        byte[] key = Hex.decode("0123456789abcdeffedcba9876543210");
        byte[] iv = Hex.decode("000102030405060708090a0b0c0d0e0f");
        comma = false;
        for (String mode : new String[] {"ECB","CBC","CTR","CFB128","OFB"}) {
            for (int length : new int[] {0,1,15,16,17,31,32,33,65537}) {
                byte[] msg = new byte[length];
                for (int i=0;i<length;i++) msg[i]=(byte)i;
                String padding = mode.equals("ECB") || mode.equals("CBC") ? "PKCS7Padding" : "NoPadding";
                var cipher = Cipher.getInstance("SM4/"+mode+"/"+padding,"BC");
                var keySpec = new SecretKeySpec(key,"SM4");
                if (mode.equals("ECB")) cipher.init(Cipher.ENCRYPT_MODE,keySpec);
                else cipher.init(Cipher.ENCRYPT_MODE,keySpec,new IvParameterSpec(iv));
                System.out.print(comma ? "," : ""); comma = true;
                byte[] encrypted=cipher.doFinal(msg);
                String field = length > 1024 ? "ciphertext_sha256" : "ciphertext";
                byte[] expected = length > 1024 ? MessageDigest.getInstance("SHA-256").digest(encrypted) : encrypted;
                System.out.println("{\"mode\":\""+mode.toLowerCase(java.util.Locale.ROOT)+"\",\"length\":"+length+",\""+field+"\":\""+hex(expected)+"\"}");
            }
        }
        System.out.println("],\"gcm\":["); comma = false;
        byte[] nonce=Hex.decode("000102030405060708090a0b");
        for (byte[] aad : new byte[][] {new byte[0],Hex.decode("00ff616164")}) {
            for (byte[] msg : new byte[][] {new byte[0],message}) {
                var cipher=Cipher.getInstance("SM4/GCM/NoPadding","BC");
                cipher.init(Cipher.ENCRYPT_MODE,new SecretKeySpec(key,"SM4"),new GCMParameterSpec(128,nonce));
                cipher.updateAAD(aad);
                System.out.print(comma ? "," : ""); comma = true;
                System.out.println("{\"message\":\""+hex(msg)+"\",\"aad\":\""+hex(aad)+"\",\"ciphertext_and_tag\":\""+hex(cipher.doFinal(msg))+"\"}");
            }
        }
        System.out.println("]}");
    }
}
