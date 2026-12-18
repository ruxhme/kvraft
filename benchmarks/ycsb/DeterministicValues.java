package kvraft.bench;

/** Builds the original YCSB value using Java's incremental String hash. */
public final class DeterministicValues {
  private DeterministicValues() {
  }

  public static void appendSuffix(StringBuilder value, int size) {
    int hash = extendHash(0, value);
    while (value.length() < size) {
      value.append(':');
      hash = 31 * hash + ':';
      String digits = Integer.toString(hash);
      value.append(digits);
      hash = extendHash(hash, digits);
    }
  }

  private static int extendHash(int hash, CharSequence text) {
    for (int i = 0; i < text.length(); i++) {
      hash = 31 * hash + text.charAt(i);
    }
    return hash;
  }
}
