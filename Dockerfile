FROM eclipse-temurin:17-jdk AS build
WORKDIR /src
COPY DiceServer.java index.html /src/
RUN mkdir -p classes && javac -encoding UTF-8 -d classes DiceServer.java \
 && cp index.html classes/index.html \
 && printf 'Main-Class: DiceServer\n' > manifest.mf \
 && jar cfm DiceServer.jar manifest.mf -C classes .
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /src/DiceServer.jar /app/DiceServer.jar
ENV PORT=8080
EXPOSE 8080
CMD ["java", "-jar", "DiceServer.jar"]
