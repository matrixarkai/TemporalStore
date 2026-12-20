// ScalaPB generates the message classes AND the grpc-java-backed Future stubs from the repo's own
// proto/temporalstore/v1/temporalstore.proto, so the adapter never hand-writes a wire message.
addSbtPlugin("com.thesamet" % "sbt-protoc" % "1.0.7")
libraryDependencies += "com.thesamet.scalapb" %% "compilerplugin" % "0.11.15"
