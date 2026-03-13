import java.io.*;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;
import java.util.Base64;
import java.util.concurrent.*;
import java.util.stream.Collectors;
import java.util.zip.*;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.function.Supplier;

public class Deserializer {  // Renamed to match filename
    
    private final Path sourceDir;
    private final Path destDir;
    private final List<DataItem> dataItems = new CopyOnWriteArrayList<>();  // Thread-safe
    private final ExecutorService executor;
    
public static class DataItem implements Serializable {
        private String type;
        private String filename;
        private String relativePath;
        private String base64Data;
        private String content;
        private long size;
        
        public DataItem() {}
        
        public DataItem(String type, String filename, String relativePath, String base64Data, String content, long size) {
            this.type = type;
            this.filename = filename;
            this.relativePath = relativePath;
            this.base64Data = base64Data;
            this.content = content;
            this.size = size;
        }
        
        // Getters and setters (unchanged)
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public String getFilename() { return filename; }
        public void setFilename(String filename) { this.filename = filename; }
        public String getRelativePath() { return relativePath; }
        public void setRelativePath(String relativePath) { this.relativePath = relativePath; }
        public String getBase64Data() { return base64Data; }
        public void setBase64Data(String base64Data) { this.base64Data = base64Data; }
        public String getContent() { return content; }
        public void setContent(String content) { this.content = content; }
        public long getSize() { return size; }
        public void setSize(long size) { this.size = size; }
    }
    
    public Deserializer(String sourceDir, String destDir) throws IOException {
        this.sourceDir = Paths.get(sourceDir).toAbsolutePath().normalize();
        this.destDir = Paths.get(destDir).toAbsolutePath().normalize();
        Files.createDirectories(this.destDir);
        this.executor = Executors.newVirtualThreadPerTaskExecutor();  // Java 21+, efficient for IO
    }
    
    public CompletableFuture<Void> collectDataAsync() {
        System.out.println("Async collecting data from: " + sourceDir);
        
        Set<String> imageExtensions = Set.of(".png", ".jpg", ".jpeg", ".gif", ".bmp", ".tiff");
        Set<String> textExtensions = Set.of(".txt", ".md", ".json", ".csv", ".log", ".xml", ".yaml", ".yml");
        
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        
        try {
            Files.walkFileTree(sourceDir, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
                    String fileName = file.getFileName().toString().toLowerCase();
                    String extension = "";
                    
                    int dotIndex = fileName.lastIndexOf('.');
                    if (dotIndex > 0) {
                        extension = fileName.substring(dotIndex).toLowerCase();
                    }
                    
                    String relativePath = sourceDir.relativize(file).toString();
                    
                    try {
                        if (imageExtensions.contains(extension)) {
                            futures.add(processImageAsync(file, relativePath));
                        } else if (textExtensions.contains(extension)) {
                            futures.add(processTextAsync(file, relativePath));
                        }
                    } catch (Exception e) {
                        System.err.println("Error submitting " + file + ": " + e.getMessage());
                    }
                    
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException e) {
            return CompletableFuture.failedFuture(e);
        }
        
        // Wait for all processing
        CompletableFuture<Void> allFutures = CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
        allFutures.thenRun(() -> System.out.println("Collected async " + dataItems.size() + " items"));
        return allFutures;
    }
    
    private CompletableFuture<Void> processImageAsync(Path imagePath, String relativePath) {
        return CompletableFuture.runAsync(() -> {
            try {
                byte[] imageBytes = Files.readAllBytes(imagePath);
                String base64Image = Base64.getEncoder().encodeToString(imageBytes);
                
                DataItem item = new DataItem("image", imagePath.getFileName().toString(), 
                                           relativePath, base64Image, null, imagePath.toFile().length());
                dataItems.add(item);
            } catch (IOException e) {
                System.err.println("Error processing image " + imagePath + ": " + e.getMessage());
            }
        }, executor);
    }
    
    private CompletableFuture<Void> processTextAsync(Path textPath, String relativePath) {
        return CompletableFuture.runAsync(() -> {
            try {
                String content = new String(Files.readAllBytes(textPath), StandardCharsets.UTF_8);
                
                DataItem item = new DataItem("text", textPath.getFileName().toString(), 
                                           relativePath, null, content, textPath.toFile().length());
                dataItems.add(item);
            } catch (IOException e) {
                System.err.println("Error processing text " + textPath + ": " + e.getMessage());
            }
        }, executor);
    }
    
    public CompletableFuture<Void> serializeToBinaryAsync(String outputFile) {
        return CompletableFuture.runAsync(() -> {
            String outputPath = destDir.resolve(outputFile).toString();
            try (ObjectOutputStream oos = new ObjectOutputStream(new FileOutputStream(outputPath))) {
                oos.writeObject(new ArrayList<>(dataItems));  // Copy for safety
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            System.out.println("Serialized async to binary: " + outputPath);
        }, executor);
    }
    
    public CompletableFuture<Void> serializeToJsonAsync(String outputFile) {
        return CompletableFuture.runAsync(() -> {
            String jsonContent = dataItems.stream()
                .map(item -> String.format(
                    "{\"type\":\"%s\",\"filename\":\"%s\",\"relativePath\":\"%s\",\"size\":%d,\"base64Data\":%s,\"content\":%s}",
                    escapeJson(item.getType()),
                    escapeJson(item.getFilename()),
                    escapeJson(item.getRelativePath()),
                    item.getSize(),
                    item.getBase64Data() != null ? "\"" + escapeJson(item.getBase64Data()) + "\"" : "null",
                    item.getContent() != null ? "\"" + escapeJson(item.getContent()) + "\"" : "null"
                ))
                .collect(Collectors.joining(",\n"));
            
            String json = "[\n" + jsonContent + "\n]";
            
            String outputPathStr = destDir.resolve(outputFile).toString();
            try {
                Files.write(Paths.get(outputPathStr), json.getBytes(StandardCharsets.UTF_8));
                System.out.println("Serialized async to JSON: " + outputPathStr);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }, executor);
    }
    
    private static String escapeJson(String str) {
        if (str == null) return "";
        return str.replace("\\", "\\\\")
                  .replace("\"", "\\\"")
                  .replace("\b", "\\b")
                  .replace("\f", "\\f")
                  .replace("\n", "\\n")
                  .replace("\r", "\\r")
                  .replace("\t", "\\t");
    }
    
    public static CompletableFuture<List<DataItem>> deserializeBinaryAsync(String serializedFile) {
        return CompletableFuture.supplyAsync(() -> {
            try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(serializedFile))) {
                @SuppressWarnings("unchecked")
                List<DataItem> items = (List<DataItem>) ois.readObject();
                return items;
            } catch (IOException | ClassNotFoundException e) {
                throw new RuntimeException(e);
            }
        });
    }
    
    public static CompletableFuture<Void> restoreFilesAsync(List<DataItem> dataItems, Path destDir, ExecutorService executor) {
        List<CompletableFuture<Void>> futures = dataItems.stream()
            .map(item -> CompletableFuture.runAsync(() -> {
                try {
                    Path outputPath = destDir.resolve(item.getRelativePath());
                    Files.createDirectories(outputPath.getParent());
                    
                    if ("image".equals(item.getType())) {
                        byte[] imageBytes = Base64.getDecoder().decode(item.getBase64Data());
                        Files.write(outputPath, imageBytes);
                        System.out.println("Restored image async: " + outputPath);
                    } else if ("text".equals(item.getType())) {
                        Files.write(outputPath, item.getContent().getBytes(StandardCharsets.UTF_8));
                        System.out.println("Restored text async: " + outputPath);
                    }
                } catch (IOException e) {
                    System.err.println("Error restoring " + item.getRelativePath() + ": " + e.getMessage());
                }
            }, executor))
            .toList();
        
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
    }
    
    public void close() {
        executor.shutdown();
    }
    
    // Main method updated for async
    public static void main(String[] args) {
        Deserializer serializer = null;
        try {
            String sourceDir = "source_data";
            String destDir = "serialized_data";
            
            Files.createDirectories(Paths.get(sourceDir));
            Files.createDirectories(Paths.get(destDir));
            
            serializer = new Deserializer(sourceDir, destDir);
            
            // Chain async operations
            final Deserializer ser = serializer;
            ser.collectDataAsync()
                .thenCompose(v -> ser.serializeToBinaryAsync("data.ser"))
                .thenCompose(v -> ser.serializeToJsonAsync("data.json"))
                .thenCompose(v -> 
                    Deserializer.deserializeBinaryAsync(destDir + "/data.ser")
                        .thenCompose(data -> Deserializer.restoreFilesAsync(data, Paths.get(destDir, "restored"), ser.executor))
                )
                .join();  // Wait for completion
            
            System.out.println("Async serialization complete!");
            
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            if (serializer != null) {
                serializer.close();
            }
        }
    }
}
