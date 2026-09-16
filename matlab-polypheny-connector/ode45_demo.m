clear all; clc; close all

% Example: exponential decay  dy/dt = -2y,  y(0) = 1
f = @(t,y) -2*y;           % define the differential equation
y = @(t) exp(-2*t);        % analytic soltuon
t = linspace(0,5,1000);    % linspace to plot analytic solution
tspan = [0 5];             % time interval
y0 = 1;                    % initial condition

[t45, y45] = ode45(f, tspan, y0);  % solve ODE numerically
[t23, y23] = ode23(f, tspan, y0);  % solve ODE numerically

subplot(3,1,1)
plot(t, y(t), 'LineWidth',2,"Color","g")
xlabel('Time t')
ylabel('y(t)')
title('Analytic solution for dy/dt = -2y')
subplot(3,1,2)
plot(t45, y45, 'LineWidth',2,'Color',"r")
xlabel('Time t')
ylabel('y(t)')
title('Solution of ode45 for dy/dt = -2y')
grid on
subplot(3,1,3)
plot(t23, y23, 'LineWidth',2)
xlabel('Time t')
ylabel('y(t)')
title('Solution of ode23 for dy/dt = -2y')
grid on
