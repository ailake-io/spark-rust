JPEGs written by cjpeg (libjpeg-turbo 3.1.3) and the pixels Spark 4.3.0's
image source (JDK 21 ImageIO) decoded from them: <case>.bin is the image
struct's data column (BGR, row-major). A case without .bin is an invalid
row in Spark (arith: arithmetic coding, unsupported by ImageIO).
