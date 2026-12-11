package co.paralleluniverse.fuse;

import java.io.IOException;
import java.io.Serial;


final class FuseException extends IOException {

    @Serial
    private static final long serialVersionUID = -3323428017667312747L;

    FuseException(int returnCode) {
        super("FUSE returned error code " + returnCode);
    }
}
