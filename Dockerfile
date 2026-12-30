FROM eclipse-temurin:17-jre
WORKDIR /app
COPY DiceServer.jar /app/DiceServer.jar
ENV PORT=8080
EXPOSE 8080
CMD ["java", "-jar", "DiceServer.jar"]
