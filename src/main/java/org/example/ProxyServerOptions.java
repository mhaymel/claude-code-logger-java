package org.example;

public class ProxyServerOptions {
    public int localPort = 8000;
    public String remoteHost = "api.anthropic.com";
    public int remotePort = 443;
    public boolean useHttps = true;
    public boolean localHttps = false;
    public boolean logBody = false;
    public boolean mergeSse = false;
    public boolean debug = false;
    public boolean chatMode = true;
    public boolean verbose = false;
    public boolean metrics = false;
    public double budget = 0;   // spending cap in USD; 0 = unset
}
